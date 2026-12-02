//! The test service on [`grpc_sans_io::Server`]: a host TCP server, one
//! thread per connection. Unary methods go through the generated
//! `dispatch`; streaming methods are driven by the server events with the
//! generated message helpers.

use crate::sansio::test_server;
use crate::sansio::{self, test_server::Method};
use grpc_sans_io::{
    Call, Code, Compression, Metadata, MetadataValue, Server, ServerConfig, ServerEvent, Status,
    StreamId,
};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::time::{Duration, Instant};

pub fn spawn() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let stream = stream.unwrap();
            std::thread::spawn(move || connection(stream));
        }
    });
    addr
}

/// Copies the `x-*` entries of `from` to `to`, keys prefixed.
fn echo_x(from: &Metadata, to: &mut Metadata, prefix: &str) {
    for (key, value) in from.iter() {
        if !key.starts_with("x-") {
            continue;
        }
        let key = format!("{prefix}{key}");
        match value {
            MetadataValue::Ascii(s) => to.insert(&key, s).unwrap(),
            MetadataValue::Binary(b) => to.insert_bin(&key, b).unwrap(),
        }
    }
}

/// The unary methods. The fields carry what `dispatch` cannot: call
/// details in, response metadata out.
#[derive(Default)]
struct Svc {
    wire_bytes: u64,
    timeout: Option<Duration>,
    headers: Metadata,
    trailers: Metadata,
}

impl test_server::Test for Svc {
    async fn echo(
        &mut self,
        request: sansio::EchoRequest,
        _: &Metadata,
    ) -> Result<sansio::EchoResponse, Status> {
        Ok(sansio::EchoResponse {
            text: request.text,
            payload: request.payload,
            wire_bytes: self.wire_bytes,
            encoding: String::new(),
        })
    }

    async fn fail(
        &mut self,
        request: sansio::FailRequest,
        metadata: &Metadata,
    ) -> Result<(), Status> {
        echo_x(metadata, &mut self.trailers, "t-");
        Err(Status::new(
            Code::from_u32(request.code as u32),
            request.message,
        ))
    }

    async fn echo_metadata(&mut self, _: (), metadata: &Metadata) -> Result<(), Status> {
        echo_x(metadata, &mut self.headers, "");
        echo_x(metadata, &mut self.trailers, "t-");
        Ok(())
    }

    async fn slow(
        &mut self,
        request: sansio::SlowRequest,
        _: &Metadata,
    ) -> Result<sansio::SlowResponse, Status> {
        let sleep = Duration::from_millis(request.sleep_ms.into());
        match self.timeout {
            Some(t) if t < sleep => {
                std::thread::sleep(t);
                Err(Status::new(Code::DeadlineExceeded, "deadline exceeded"))
            }
            t => {
                std::thread::sleep(sleep);
                Ok(sansio::SlowResponse {
                    has_timeout: t.is_some(),
                    timeout_ms: t.map_or(0, |t| t.as_millis() as u64),
                })
            }
        }
    }
}

/// Runs a future that never waits (the methods above don't).
fn block_on<F: Future>(f: F) -> F::Output {
    let mut f = std::pin::pin!(f);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    loop {
        if let std::task::Poll::Ready(v) = f.as_mut().poll(&mut cx) {
            return v;
        }
    }
}

/// A call in progress.
struct Open {
    call: Call,
    method: Method,
    request: Option<Vec<u8>>,
    sum: i64,
    count: u32,
}

fn connection(mut sock: TcpStream) {
    sock.set_nodelay(true).unwrap();
    let mut server = Server::with_config(ServerConfig {
        // The same settings as the tonic server (tonic_server.rs).
        max_message_size: crate::tonic_server::MAX_MESSAGE,
        accept_compressed: vec![Compression::Gzip],
        send_compressed: vec![Compression::Gzip],
        ..ServerConfig::default()
    });
    // Slow calls do not sleep: they are answered when due, so the server's
    // deadline handling (handle_timeout) can end them first, as tonic's.
    let start = Instant::now();
    let mut slow: Vec<(StreamId, Duration, Vec<u8>)> = Vec::new();
    let mut open: HashMap<StreamId, Open> = HashMap::new();
    let mut svc = Svc::default();
    let mut buf = vec![0u8; 64 * 1024];
    let mut rx = 0u64;
    loop {
        let out = server.pending_output();
        if !out.is_empty() {
            let n = out.len();
            if sock.write_all(out).is_err() {
                return;
            }
            server.advance_output(n);
        }
        if server.is_closed() {
            return;
        }
        let wake = slow
            .iter()
            .map(|(_, due, _)| *due)
            .chain(server.next_timeout())
            .min();
        let wait = wake.map(|w| {
            w.saturating_sub(start.elapsed())
                .max(Duration::from_millis(1))
        });
        sock.set_read_timeout(wait).unwrap();
        let received = match sock.read(&mut buf) {
            Ok(0) => return,
            Ok(n) => Some(n),
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                None
            }
            Err(_) => return,
        };
        let now = start.elapsed();
        server.handle_timeout(now);
        slow.retain(|(stream, due, reply)| {
            if *due > now {
                return true;
            }
            // Fails if the deadline ended the call first.
            let _ = server.respond(*stream, Ok(reply));
            false
        });
        if let Some(n) = received {
            rx += n as u64;
            server.receive(&buf[..n]);
        }
        while let Some(event) = server.poll_event() {
            match event {
                ServerEvent::Call(call) => match Method::from_path(&call.path) {
                    Some(method) => {
                        open.insert(
                            call.stream,
                            Open {
                                call,
                                method,
                                request: None,
                                sum: 0,
                                count: 0,
                            },
                        );
                    }
                    // tonic answers unknown paths with an empty UNIMPLEMENTED.
                    None => {
                        let _ = server.finish(call.stream, &Status::unimplemented(""));
                    }
                },
                ServerEvent::Message { stream, message } => {
                    let Some(o) = open.get_mut(&stream) else {
                        continue;
                    };
                    match o.method {
                        Method::Sum => match test_server::decode_sum_request(&message) {
                            Ok(r) if r.value < 0 => {
                                // Fails while the client is still sending.
                                open.remove(&stream);
                                let status = Status::new(Code::InvalidArgument, "negative value");
                                let _ = server.finish(stream, &status);
                            }
                            Ok(r) => {
                                o.sum += r.value;
                                o.count += 1;
                            }
                            Err(status) => {
                                open.remove(&stream);
                                let _ = server.finish(stream, &status);
                            }
                        },
                        Method::Chat => match test_server::decode_chat_request(&message) {
                            Ok(r) => {
                                let reply = sansio::EchoResponse {
                                    text: r.text,
                                    payload: r.payload,
                                    wire_bytes: rx,
                                    encoding: String::new(),
                                };
                                let _ = server.send_message(
                                    stream,
                                    &test_server::encode_chat_response(&reply),
                                );
                            }
                            Err(status) => {
                                open.remove(&stream);
                                let _ = server.finish(stream, &status);
                            }
                        },
                        // Unary and server streaming: the first request
                        // counts, as in tonic.
                        _ => {
                            if o.request.is_none() {
                                o.request = Some(message);
                            }
                        }
                    }
                }
                ServerEvent::HalfClose { stream } => {
                    let Some(o) = open.remove(&stream) else {
                        continue;
                    };
                    let single = !matches!(o.method, Method::Sum | Method::Chat);
                    if single && o.request.is_none() {
                        let status = Status::internal("Missing request message.");
                        let _ = server.finish(stream, &status);
                        continue;
                    }
                    let message = o.request.unwrap_or_default();
                    match o.method {
                        Method::Slow => match test_server::decode_slow_request(&message) {
                            Ok(r) => {
                                let t = o.call.timeout;
                                let reply = sansio::SlowResponse {
                                    has_timeout: t.is_some(),
                                    timeout_ms: t.map_or(0, |t| t.as_millis() as u64),
                                };
                                let due =
                                    start.elapsed() + Duration::from_millis(r.sleep_ms.into());
                                slow.push((stream, due, test_server::encode_slow_response(&reply)));
                            }
                            Err(status) => {
                                let _ = server.finish(stream, &status);
                            }
                        },
                        Method::Count => match test_server::decode_count_request(&message) {
                            Ok(r) => {
                                for index in 0..r.n {
                                    let reply = sansio::CountResponse {
                                        index,
                                        payload: vec![index as u8; r.size as usize],
                                    };
                                    let _ = server.send_message(
                                        stream,
                                        &test_server::encode_count_response(&reply),
                                    );
                                }
                                let _ = server.finish(stream, &Status::ok());
                            }
                            Err(status) => {
                                let _ = server.finish(stream, &status);
                            }
                        },
                        Method::Sum => {
                            let reply = sansio::SumResponse {
                                sum: o.sum,
                                count: o.count,
                            };
                            let reply = test_server::encode_sum_response(&reply);
                            let _ = server.respond(stream, Ok(&reply));
                        }
                        Method::Chat => {
                            let _ = server.finish(stream, &Status::ok());
                        }
                        _ => {
                            svc.wire_bytes = rx;
                            svc.timeout = o.call.timeout;
                            svc.headers = Metadata::new();
                            svc.trailers = Metadata::new();
                            let result = block_on(test_server::dispatch(
                                &mut svc,
                                &o.call.path,
                                &o.call.metadata,
                                &message,
                            ))
                            .expect("a unary method");
                            if !svc.headers.is_empty() {
                                let _ = server.send_headers(stream, &svc.headers);
                            }
                            let status = match result {
                                Ok(reply) => {
                                    let _ = server.send_message(stream, &reply);
                                    Status::ok()
                                }
                                Err(status) => status,
                            };
                            let _ = server.finish_with_trailers(stream, &status, &svc.trailers);
                        }
                    }
                }
                ServerEvent::Aborted { stream, .. } => {
                    open.remove(&stream);
                }
            }
        }
    }
}
