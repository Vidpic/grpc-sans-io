//! (d) Differential check: the same edge-case calls go to the tonic server
//! and to the grpc-sans-io server (both configured alike), driven by the
//! same grpc-sans-io client. Status code, message and reply must match.

use crate::ok;
use crate::sansio::{self, test_client};
use crate::sansio_client::{Conn, config};
use grpc_sans_io::{ClientConfig, Code, Compression, Metadata};
use prost::Message;
use std::net::SocketAddr;
use std::time::Duration;

/// What a call ended with: status and the text of an Echo reply.
#[derive(Debug, PartialEq)]
struct Seen {
    code: Code,
    message: String,
    details: Vec<u8>,
    reply_text: Option<String>,
}

type Case = (&'static str, fn(SocketAddr) -> Seen);

fn seen(conn: &mut Conn, stream: u32) -> Seen {
    let o = conn.finish(stream);
    let reply_text = o
        .messages
        .first()
        .and_then(|m| sansio::EchoResponse::decode(&m[..]).ok())
        .map(|r| r.text);
    Seen {
        code: o.status.code,
        message: o.status.message,
        details: o.status.details,
        reply_text,
    }
}

/// A call with raw request messages (not necessarily valid protobuf).
fn raw(
    addr: SocketAddr,
    cfg: ClientConfig,
    path: &str,
    messages: &[&[u8]],
    timeout: Option<Duration>,
) -> Seen {
    let mut conn = Conn::connect(addr, cfg);
    let s = conn
        .client
        .start_call(path, &Metadata::new(), timeout)
        .unwrap();
    for m in messages {
        conn.client.send_message(s, m).unwrap();
    }
    conn.client.close_send(s).unwrap();
    seen(&mut conn, s)
}

fn echo_bytes(text: &str) -> Vec<u8> {
    sansio::EchoRequest {
        text: text.into(),
        payload: Vec::new(),
    }
    .encode_to_vec()
}

const CASES: &[Case] = &[
    ("unknown method", |a| {
        raw(a, config(a), "/interop.Test/Nope", &[b""], None)
    }),
    ("unknown service", |a| {
        raw(a, config(a), "/other.Svc/Echo", &[b""], None)
    }),
    ("malformed request message", |a| {
        raw(
            a,
            config(a),
            "/interop.Test/Echo",
            &[&[0x0A, 0xFF, 0xFF]],
            None,
        )
    }),
    ("no request message", |a| {
        raw(a, config(a), "/interop.Test/Echo", &[], None)
    }),
    ("two request messages (the first counts)", |a| {
        raw(
            a,
            config(a),
            "/interop.Test/Echo",
            &[&echo_bytes("first"), &echo_bytes("second")],
            None,
        )
    }),
    ("request over the size limit", |a| {
        let big = vec![0u8; crate::tonic_server::MAX_MESSAGE + 1];
        raw(a, config(a), "/interop.Test/Echo", &[&big], None)
    }),
    ("encoding the server does not accept", |a| {
        let mut cfg = config(a);
        cfg.send_compressed = Some(Compression::Deflate);
        raw(a, cfg, "/interop.Test/Echo", &[&echo_bytes("x")], None)
    }),
    ("deadline before the reply", |a| {
        let req = sansio::SlowRequest { sleep_ms: 600 }.encode_to_vec();
        raw(
            a,
            config(a),
            "/interop.Test/Slow",
            &[&req],
            Some(Duration::from_millis(150)),
        )
    }),
    ("error status with special characters", |a| {
        let mut conn = Conn::connect(a, config(a));
        let req = sansio::FailRequest {
            code: Code::NotFound as i32,
            message: "nicht da? <%> {\"#`} ünï ✓".into(),
        };
        let s = test_client::fail(&mut conn.client, &req, &Metadata::new(), None).unwrap();
        seen(&mut conn, s)
    }),
    ("unknown status code number", |a| {
        let mut conn = Conn::connect(a, config(a));
        let req = sansio::FailRequest {
            code: 99,
            message: "out of range".into(),
        };
        let s = test_client::fail(&mut conn.client, &req, &Metadata::new(), None).unwrap();
        seen(&mut conn, s)
    }),
    ("plain echo", |a| {
        raw(
            a,
            config(a),
            "/interop.Test/Echo",
            &[&echo_bytes("hello")],
            None,
        )
    }),
];

pub fn run(tonic: SocketAddr, sansio: SocketAddr) {
    for (name, case) in CASES {
        let want = case(tonic);
        let got = case(sansio);
        assert_eq!(got, want, "{name}: grpc-sans-io server differs from tonic");
        ok(
            "same as tonic",
            &format!(
                "{name} ({:?}{})",
                want.code,
                if want.message.is_empty() {
                    String::new()
                } else {
                    format!(": {}", want.message)
                }
            ),
        );
    }
}
