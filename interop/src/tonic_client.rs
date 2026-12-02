//! (a) A tonic client against the grpc-sans-io server of `host_server`,
//! and (c) many concurrent calls on one connection.

use crate::pb::{self, test_client::TestClient};
use crate::tonic_server::MAX_MESSAGE;
use crate::{BIN_VALUE, ERR_MESSAGE, LARGE, TEXT_VALUE, ok, random_payload};
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio_stream::wrappers::ReceiverStream;
use tonic::codec::CompressionEncoding;
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::transport::Channel;
use tonic::{Code, Request};

type Client = TestClient<Channel>;

async fn connect(addr: SocketAddr) -> Client {
    TestClient::connect(format!("http://{addr}"))
        .await
        .unwrap()
        .max_decoding_message_size(MAX_MESSAGE)
        .max_encoding_message_size(MAX_MESSAGE)
}

fn with_metadata<T>(message: T) -> Request<T> {
    let mut req = Request::new(message);
    let md = req.metadata_mut();
    md.insert("x-text", TEXT_VALUE.parse().unwrap());
    md.insert_bin("x-data-bin", MetadataValue::from_bytes(BIN_VALUE));
    req
}

fn check_echoed(md: &MetadataMap, prefix: &str) {
    let text = md
        .get(format!("{prefix}x-text").as_str())
        .map(|v| v.to_str().unwrap());
    assert_eq!(text, Some(TEXT_VALUE), "{md:?}");
    let bin = md
        .get_bin(format!("{prefix}x-data-bin").as_str())
        .map(|v| v.to_bytes().unwrap());
    assert_eq!(bin.as_deref(), Some(BIN_VALUE), "{md:?}");
}

async fn echo(c: &mut Client, text: &str, payload: Vec<u8>) -> pb::EchoResponse {
    let req = pb::EchoRequest {
        text: text.into(),
        payload,
    };
    c.echo(req).await.unwrap().into_inner()
}

async fn count(c: &mut Client, n: u32, size: u32) {
    let mut s = c
        .count(pb::CountRequest { n, size })
        .await
        .unwrap()
        .into_inner();
    let mut i = 0;
    while let Some(r) = s.message().await.unwrap() {
        assert_eq!(r.index, i);
        assert!(r.payload.len() == size as usize && r.payload.iter().all(|&b| b == i as u8));
        i += 1;
    }
    assert_eq!(i, n);
}

async fn sum(c: &mut Client, values: Vec<i64>) {
    let expected: i64 = values.iter().sum();
    let n = values.len() as u32;
    let reqs = tokio_stream::iter(values.into_iter().map(|value| pb::SumRequest { value }));
    let r = c.sum(reqs).await.unwrap().into_inner();
    assert_eq!((r.sum, r.count), (expected, n));
}

/// Ping-pong: each reply arrives before the next request is sent.
async fn chat(c: &mut Client, rounds: usize) {
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    let msg = |i: usize| pb::EchoRequest {
        text: format!("ping {i}"),
        payload: vec![],
    };
    // The response headers come with the first reply, so send first.
    tx.send(msg(0)).await.unwrap();
    let mut replies = c.chat(ReceiverStream::new(rx)).await.unwrap().into_inner();
    for i in 0..rounds {
        let r = replies.message().await.unwrap().expect("a reply");
        assert_eq!(r.text, format!("ping {i}"));
        if i + 1 < rounds {
            tx.send(msg(i + 1)).await.unwrap();
        }
    }
    drop(tx);
    assert!(replies.message().await.unwrap().is_none());
}

pub async fn run(addr: SocketAddr) {
    let p = "tonic client -> grpc-sans-io server";
    let mut c = connect(addr).await;

    let r = echo(&mut c, "hello", b"abc".to_vec()).await;
    assert_eq!((r.text.as_str(), &r.payload[..]), ("hello", &b"abc"[..]));
    ok(p, "unary echo (generated dispatch)");

    count(&mut c, 1000, 10).await;
    ok(p, "server streaming (1000 messages)");
    count(&mut c, 4, 1 << 20).await;
    ok(p, "server streaming (4 x 1 MiB, flow control)");

    sum(&mut c, (1..=1000).collect()).await;
    ok(p, "client streaming (1000 messages)");

    let values = (0..2000)
        .map(|i| if i == 10 { -1 } else { i })
        .map(|value| pb::SumRequest { value });
    let e = c.sum(tokio_stream::iter(values)).await.unwrap_err();
    assert_eq!(
        (e.code(), e.message()),
        (Code::InvalidArgument, "negative value")
    );
    sum(&mut c, vec![1, 2, 3]).await;
    ok(
        p,
        "server fails a client stream early; connection still usable",
    );

    chat(&mut c, 20).await;
    ok(p, "bidi streaming (20 round trips)");

    let e = c
        .fail(with_metadata(pb::FailRequest {
            code: Code::NotFound as i32,
            message: ERR_MESSAGE.into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(e.code(), Code::NotFound);
    assert_eq!(e.message(), ERR_MESSAGE);
    check_echoed(e.metadata(), "t-");
    ok(p, "error status with non-ASCII and % message, trailers");

    let r = c.echo_metadata(with_metadata(())).await.unwrap();
    // tonic merges the trailers of a unary call into the metadata.
    check_echoed(r.metadata(), "");
    check_echoed(r.metadata(), "t-");
    ok(p, "ascii and -bin metadata echoed as headers and trailers");

    // Unknown method, answered while most of a large request is still on
    // its way.
    let e = crate::call_unknown(addr, 2_400_000).await;
    assert_eq!(e.code(), Code::Unimplemented, "{e:?}");
    let e = crate::call_unknown(addr, 0).await;
    assert_eq!(e.code(), Code::Unimplemented, "{e:?}");
    ok(
        p,
        "unknown method is UNIMPLEMENTED (also with a large request pending)",
    );

    let mut req = Request::new(pb::SlowRequest { sleep_ms: 10 });
    req.set_timeout(Duration::from_secs(5));
    let r = c.slow(req).await.unwrap().into_inner();
    assert!(r.has_timeout && r.timeout_ms == 5000, "{r:?}");
    let r = c
        .slow(pb::SlowRequest { sleep_ms: 10 })
        .await
        .unwrap()
        .into_inner();
    assert!(!r.has_timeout, "{r:?}");
    ok(
        p,
        "grpc-timeout seen by the server as call.timeout (5 s), none without",
    );

    // Its own connection: the server thread sleeps.
    let mut slow = connect(addr).await;
    let mut req = Request::new(pb::SlowRequest { sleep_ms: 3000 });
    req.set_timeout(Duration::from_millis(200));
    let start = Instant::now();
    let e = slow.slow(req).await.unwrap_err();
    let elapsed = start.elapsed();
    assert!(
        matches!(e.code(), Code::DeadlineExceeded | Code::Cancelled)
            && elapsed < Duration::from_millis(2000),
        "{e:?} after {elapsed:?}"
    );
    ok(
        p,
        &format!("200 ms deadline ({:?}: {})", e.code(), e.message()),
    );

    let payload = random_payload(LARGE);
    let r = echo(&mut c, "large", payload.clone()).await;
    assert!(r.payload == payload);
    ok(p, &format!("large messages ({LARGE} bytes both ways)"));

    // Compression: the server counts the request bytes on the wire, and
    // compresses its response with gzip because the client accepts it.
    let mut gz = connect(addr)
        .await
        .send_compressed(CompressionEncoding::Gzip)
        .accept_compressed(CompressionEncoding::Gzip);
    let payload = vec![b'z'; LARGE];
    let req = pb::EchoRequest {
        text: "gzip".into(),
        payload: payload.clone(),
    };
    let resp = gz.echo(req).await.unwrap();
    let encoding = resp
        .metadata()
        .get("grpc-encoding")
        .map(|v| v.to_str().unwrap().to_string());
    let r = resp.into_inner();
    assert!(r.payload == payload);
    assert!(
        r.wire_bytes < LARGE as u64 / 10,
        "request not compressed: {} bytes",
        r.wire_bytes
    );
    assert_eq!(encoding.as_deref(), Some("gzip"));
    ok(
        p,
        &format!(
            "gzip both ways ({LARGE} bytes, server received {} on the wire)",
            r.wire_bytes
        ),
    );

    // (c) Many concurrent calls of every kind on one connection.
    let start = Instant::now();
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..100 {
        let mut c = c.clone();
        tasks.spawn(async move {
            let r = echo(&mut c, &format!("c{i}"), vec![i as u8; 1000]).await;
            assert_eq!(r.text, format!("c{i}"));
        });
    }
    for _ in 0..10 {
        let mut c1 = c.clone();
        tasks.spawn(async move { count(&mut c1, 100, 1000).await });
        let mut c2 = c.clone();
        tasks.spawn(async move { sum(&mut c2, (0..100).collect()).await });
        let mut c3 = c.clone();
        tasks.spawn(async move { chat(&mut c3, 10).await });
    }
    for _ in 0..4 {
        let mut c = c.clone();
        tasks.spawn(async move {
            let payload = random_payload(1 << 20);
            assert!(echo(&mut c, "big", payload.clone()).await.payload == payload);
        });
    }
    let n = tasks.len();
    while let Some(r) = tasks.join_next().await {
        r.unwrap();
    }
    ok(
        p,
        &format!(
            "{n} concurrent calls on one connection (unary, 1 MiB, server/client/bidi streaming) in {:?}",
            start.elapsed()
        ),
    );
}
