//! Interop tests of `grpc-sans-io` against tonic, over TCP on the host.
//! Run with `just interop`.
//!
//! - A tonic client calls `Echo` and `Fail` of the test service
//!   (`proto/test.proto`), answered by hand on `grpc_sans_io::UnaryServer`.
//! - (a) A tonic client calls the test service (`proto/test.proto`) on
//!   `grpc_sans_io::Server` with the code of `grpc-sans-io-build`.
//! - (b) `grpc_sans_io::Client` with the generated helpers calls the test
//!   service on a tonic server.
//! - (c) Many concurrent calls on one connection, both ways.
//!
//! Prints one line per check and `ALL OK`; any failure panics (non-zero
//! exit).

mod differential;
mod host_server;
mod sansio_client;
mod tonic_client;
mod tonic_server;

use prost::Message;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::time::Duration;

/// tonic code for the test service.
pub mod pb {
    tonic::include_proto!("interop");
}
/// grpc-sans-io code for the test service.
pub mod sansio {
    include!(concat!(env!("OUT_DIR"), "/sansio/interop.rs"));
}

use pb::test_client::TestClient;

/// Error message with non-ASCII characters, `%` and a valid escape that
/// must not be decoded.
pub const ERR_MESSAGE: &str = "Fehler: 100% kaputt – ünïcødé ✓ %41 日本";
pub const TEXT_VALUE: &str = "hello world, 100%";
pub const BIN_VALUE: &[u8] = &[0, 1, 2, 0x7f, 0x80, 0xfe, 0xff];
/// Large message size (3 MiB + a bit).
pub const LARGE: usize = 3 * 1024 * 1024 + 17;

pub fn ok(part: &str, check: &str) {
    println!("ok  [{part}] {check}");
}

/// Incompressible bytes (xorshift).
pub fn random_payload(len: usize) -> Vec<u8> {
    let mut x = 0x2545_f491_4f6c_dd1du64 ^ len as u64;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

/// Unary-only server on the low-level `grpc_sans_io::UnaryServer`, answering
/// `Echo` and `Fail` of the test service by hand.
fn serve_connection(listener: TcpListener) {
    for stream in listener.incoming() {
        let mut stream = stream.unwrap();
        std::thread::spawn(move || {
            let mut conn = grpc_sans_io::UnaryServer::new();
            let mut buf = vec![0u8; 4096];
            loop {
                let out = conn.pending_output().to_vec();
                if !out.is_empty() {
                    stream.write_all(&out).unwrap();
                    conn.advance_output(out.len());
                }
                if conn.is_closed() {
                    return;
                }
                let n = match stream.read(&mut buf) {
                    Ok(0) | Err(_) => return,
                    Ok(n) => n,
                };
                conn.receive(&buf[..n]);
                while let Some(req) = conn.poll_request() {
                    let reply: Result<Vec<u8>, grpc_sans_io::Status> = match req.path.as_str() {
                        "/interop.Test/Echo" => {
                            let r = pb::EchoRequest::decode(&req.message[..]).unwrap();
                            Ok(pb::EchoResponse {
                                text: r.text,
                                payload: r.payload,
                                ..Default::default()
                            }
                            .encode_to_vec())
                        }
                        "/interop.Test/Fail" => {
                            let r = pb::FailRequest::decode(&req.message[..]).unwrap();
                            Err(grpc_sans_io::Status::new(
                                grpc_sans_io::Code::from_u32(r.code as u32),
                                r.message,
                            ))
                        }
                        _ => Err(grpc_sans_io::Status::new(
                            grpc_sans_io::Code::Unimplemented,
                            format!("unknown {}", req.path),
                        )),
                    };
                    match &reply {
                        Ok(m) => conn.respond(req.stream_id, Ok(m)),
                        Err(s) => conn.respond(req.stream_id, Err(s.clone())),
                    }
                }
            }
        });
    }
}

async fn connection_checks() {
    let p = "tonic client -> grpc-sans-io UnaryServer";
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || serve_connection(listener));

    let mut c = TestClient::connect(format!("http://{addr}")).await.unwrap();

    let e = c
        .fail(pb::FailRequest {
            code: tonic::Code::AlreadyExists as i32,
            message: ERR_MESSAGE.into(),
        })
        .await
        .unwrap_err();
    assert_eq!(e.code(), tonic::Code::AlreadyExists);
    assert_eq!(e.message(), ERR_MESSAGE);
    ok(p, "error status");

    let req = pb::EchoRequest {
        text: TEXT_VALUE.into(),
        payload: vec![],
    };
    let r = c.echo(req).await.unwrap().into_inner();
    assert_eq!(r.text, TEXT_VALUE);
    ok(p, "unary echo");

    // ~1.7 MB request: many DATA frames, needs WINDOW_UPDATEs to get through.
    let payload = random_payload(1_700_000);
    let req = pb::EchoRequest {
        text: String::new(),
        payload: payload.clone(),
    };
    let size = req.encoded_len();
    let r = c.echo(req).await.unwrap().into_inner();
    assert!(r.payload == payload);
    ok(p, &format!("large echo ({size} bytes)"));

    // Concurrent calls on one connection (multiplexed streams).
    let mut tasks = Vec::new();
    for i in 0..20 {
        let mut c = c.clone();
        tasks.push(tokio::spawn(async move {
            let req = pb::EchoRequest {
                text: i.to_string(),
                payload: vec![],
            };
            (i, c.echo(req).await.unwrap().into_inner().text)
        }));
    }
    for t in tasks {
        let (i, text) = t.await.unwrap();
        assert_eq!(text, i.to_string());
    }
    ok(p, "20 concurrent calls");

    let e = call_unknown(addr, 0).await;
    assert_eq!(e.code(), tonic::Code::Unimplemented, "{e:?}");
    ok(p, "unknown method is UNIMPLEMENTED");
}

/// Calls `/interop.Test/Unknown`, a method no server implements, with a
/// request of about `payload` bytes, and returns the error.
pub async fn call_unknown(addr: SocketAddr, payload: usize) -> tonic::Status {
    let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready().await.unwrap();
    let req = pb::EchoRequest {
        text: String::new(),
        payload: vec![1; payload],
    };
    grpc.unary::<_, pb::EchoResponse, _>(
        tonic::Request::new(req),
        "/interop.Test/Unknown".parse().unwrap(),
        tonic_prost::ProstCodec::default(),
    )
    .await
    .unwrap_err()
}

#[tokio::main]
async fn main() {
    // A hang is a failure too.
    std::thread::spawn(|| {
        std::thread::sleep(Duration::from_secs(120));
        eprintln!("FAILED: timeout");
        std::process::exit(1);
    });

    connection_checks().await;

    let host = host_server::spawn();
    tonic_client::run(host).await;

    let tonic = tonic_server::spawn().await;
    tokio::task::spawn_blocking(move || sansio_client::run(tonic))
        .await
        .unwrap();

    tokio::task::spawn_blocking(move || differential::run(tonic, host))
        .await
        .unwrap();

    println!("ALL OK");
}
