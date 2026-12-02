//! (b) The grpc-sans-io client, driven over a std `TcpStream` with the
//! generated helpers, against the tonic server.

use crate::sansio::{self, test_client};
use crate::{BIN_VALUE, ERR_MESSAGE, LARGE, TEXT_VALUE, ok, random_payload};
use grpc_sans_io::{
    Client, ClientConfig, ClientEvent, Code, Compression, Metadata, Status, StreamId,
};
use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant};

/// A client connection and its socket.
pub(crate) struct Conn {
    pub(crate) client: Client,
    sock: TcpStream,
    events: VecDeque<ClientEvent>,
    buf: Vec<u8>,
    /// Bytes received and sent on the socket.
    rx: usize,
    tx: usize,
}

/// Everything about a finished call.
pub(crate) struct Outcome {
    pub(crate) headers: Metadata,
    pub(crate) messages: Vec<Vec<u8>>,
    pub(crate) status: Status,
    pub(crate) trailers: Metadata,
}

fn stream_of(e: &ClientEvent) -> StreamId {
    match e {
        ClientEvent::Headers { stream, .. }
        | ClientEvent::Message { stream, .. }
        | ClientEvent::Finished { stream, .. } => *stream,
    }
}

impl Conn {
    pub(crate) fn connect(addr: SocketAddr, config: ClientConfig) -> Self {
        let sock = TcpStream::connect(addr).unwrap();
        sock.set_nodelay(true).unwrap();
        sock.set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        Self {
            client: Client::new(config),
            sock,
            events: VecDeque::new(),
            buf: vec![0; 64 * 1024],
            rx: 0,
            tx: 0,
        }
    }

    fn flush(&mut self) {
        let out = self.client.pending_output();
        if !out.is_empty() {
            let n = out.len();
            self.sock.write_all(out).unwrap();
            self.client.advance_output(n);
            self.tx += n;
        }
    }

    /// Sends what is queued, then waits for bytes and takes the events.
    fn read(&mut self) {
        self.flush();
        let n = self.sock.read(&mut self.buf).expect("read from the server");
        assert!(n > 0, "the server closed the connection");
        self.rx += n;
        self.client.receive(&self.buf[..n]);
        while let Some(e) = self.client.poll_event() {
            self.events.push_back(e);
        }
    }

    fn next_event(&mut self, stream: StreamId) -> ClientEvent {
        loop {
            if let Some(i) = self.events.iter().position(|e| stream_of(e) == stream) {
                return self.events.remove(i).unwrap();
            }
            self.read();
        }
    }

    /// The next response message of a call that must not end yet.
    fn next_message(&mut self, stream: StreamId) -> Vec<u8> {
        loop {
            match self.next_event(stream) {
                ClientEvent::Headers { .. } => {}
                ClientEvent::Message { message, .. } => return message,
                ClientEvent::Finished { status, .. } => panic!("call ended early: {status}"),
            }
        }
    }

    /// Collects the rest of a call.
    pub(crate) fn finish(&mut self, stream: StreamId) -> Outcome {
        let mut headers = Metadata::new();
        let mut messages = Vec::new();
        loop {
            match self.next_event(stream) {
                ClientEvent::Headers { metadata, .. } => headers = metadata,
                ClientEvent::Message { message, .. } => messages.push(message),
                ClientEvent::Finished {
                    status, trailers, ..
                } => {
                    return Outcome {
                        headers,
                        messages,
                        status,
                        trailers,
                    };
                }
            }
        }
    }

    /// A unary call's reply, or its error status.
    fn unary(&mut self, stream: StreamId) -> Result<Vec<u8>, Status> {
        let o = self.finish(stream);
        if !o.status.is_ok() {
            return Err(o.status);
        }
        assert_eq!(o.messages.len(), 1, "one response message");
        Ok(o.messages.into_iter().next().unwrap())
    }
}

pub(crate) fn config(addr: SocketAddr) -> ClientConfig {
    let mut c = ClientConfig::new(addr.to_string());
    c.max_message_size = 16 << 20;
    c
}

fn echo(conn: &mut Conn, text: &str, payload: Vec<u8>) -> sansio::EchoResponse {
    let req = sansio::EchoRequest {
        text: text.into(),
        payload,
    };
    let id = test_client::echo(&mut conn.client, &req, &Metadata::new(), None).unwrap();
    let reply = conn.unary(id).unwrap();
    test_client::decode_echo_response(&reply).unwrap()
}

fn test_metadata() -> Metadata {
    let mut md = Metadata::new();
    md.insert("x-text", TEXT_VALUE).unwrap();
    md.insert_bin("x-data-bin", BIN_VALUE).unwrap();
    md
}

pub fn run(addr: SocketAddr) {
    let p = "grpc-sans-io client -> tonic server";
    let mut conn = Conn::connect(addr, config(addr));
    let none = Metadata::new();

    // Unary.
    let r = echo(&mut conn, "hello", b"abc".to_vec());
    assert_eq!((r.text.as_str(), &r.payload[..]), ("hello", &b"abc"[..]));
    assert_eq!(r.encoding, "", "uncompressed request");
    ok(p, "unary echo");

    // Server streaming.
    let req = sansio::CountRequest { n: 500, size: 10 };
    let id = test_client::count(&mut conn.client, &req, &none, None).unwrap();
    let o = conn.finish(id);
    assert!(o.status.is_ok(), "{}", o.status);
    let got: Vec<_> = o
        .messages
        .iter()
        .map(|m| test_client::decode_count_response(m).unwrap())
        .collect();
    assert_eq!(got.len(), 500);
    assert!(
        got.iter()
            .enumerate()
            .all(|(i, r)| r.index == i as u32 && r.payload == [i as u8; 10])
    );
    ok(p, "server streaming (500 messages)");

    // Client streaming.
    let id = test_client::start_sum(&mut conn.client, &none, None).unwrap();
    for value in 1..=1000 {
        test_client::send_sum_request(&mut conn.client, id, &sansio::SumRequest { value }).unwrap();
    }
    conn.client.close_send(id).unwrap();
    let r = test_client::decode_sum_response(&conn.unary(id).unwrap()).unwrap();
    assert_eq!((r.sum, r.count), (500_500, 1000));
    ok(p, "client streaming (1000 messages)");

    // The server fails the call while the client is still sending.
    let id = test_client::start_sum(&mut conn.client, &none, None).unwrap();
    for value in [1, 2, -1] {
        test_client::send_sum_request(&mut conn.client, id, &sansio::SumRequest { value }).unwrap();
    }
    conn.flush();
    std::thread::sleep(Duration::from_millis(50));
    for value in 0..2000 {
        // Fails once the client knows the call is over.
        let _ = test_client::send_sum_request(&mut conn.client, id, &sansio::SumRequest { value });
    }
    let _ = conn.client.close_send(id);
    let e = conn.unary(id).unwrap_err();
    assert_eq!(
        (e.code, e.message.as_str()),
        (Code::InvalidArgument, "negative value")
    );
    assert_eq!(echo(&mut conn, "after", vec![]).text, "after");
    ok(
        p,
        "server fails a client stream early; connection still usable",
    );

    // Bidirectional, ping-pong: each reply arrives before the next request.
    let id = test_client::start_chat(&mut conn.client, &none, None).unwrap();
    for i in 0..20 {
        let req = sansio::EchoRequest {
            text: format!("ping {i}"),
            payload: vec![],
        };
        test_client::send_chat_request(&mut conn.client, id, &req).unwrap();
        let r = test_client::decode_chat_response(&conn.next_message(id)).unwrap();
        assert_eq!(r.text, format!("ping {i}"));
    }
    conn.client.close_send(id).unwrap();
    let o = conn.finish(id);
    assert!(o.status.is_ok() && o.messages.is_empty(), "{}", o.status);
    ok(p, "bidi streaming (20 round trips)");

    // Error status, its message and trailers.
    let req = sansio::FailRequest {
        code: Code::NotFound as i32,
        message: ERR_MESSAGE.into(),
    };
    let id = test_client::fail(&mut conn.client, &req, &test_metadata(), None).unwrap();
    let o = conn.finish(id);
    assert_eq!(o.status.code, Code::NotFound);
    assert_eq!(o.status.message, ERR_MESSAGE);
    assert_eq!(o.trailers.get_str("t-x-text"), Some(TEXT_VALUE));
    assert_eq!(o.trailers.get_bin("t-x-data-bin"), Some(BIN_VALUE));
    ok(p, "error status with non-ASCII and % message, trailers");

    // Unknown method.
    let id = conn
        .client
        .unary("/interop.Test/Nope", &none, None, b"")
        .unwrap();
    let e = conn.unary(id).unwrap_err();
    assert_eq!(e.code, Code::Unimplemented);
    // Answered while most of a large request still waits for window.
    let id = conn
        .client
        .unary("/interop.Test/Nope", &none, None, &random_payload(LARGE))
        .unwrap();
    let e = conn.unary(id).unwrap_err();
    assert_eq!(e.code, Code::Unimplemented);
    assert_eq!(echo(&mut conn, "after", vec![]).text, "after");
    ok(
        p,
        "unknown method is UNIMPLEMENTED (also with a large request pending)",
    );

    // Metadata as response headers.
    let id = test_client::echo_metadata(&mut conn.client, &(), &test_metadata(), None).unwrap();
    let o = conn.finish(id);
    assert!(o.status.is_ok(), "{}", o.status);
    assert_eq!(o.headers.get_str("x-text"), Some(TEXT_VALUE));
    assert_eq!(o.headers.get_bin("x-data-bin"), Some(BIN_VALUE));
    ok(p, "ascii and -bin metadata echoed as headers");

    // grpc-timeout reaches the server.
    let req = sansio::SlowRequest { sleep_ms: 10 };
    let id =
        test_client::slow(&mut conn.client, &req, &none, Some(Duration::from_secs(5))).unwrap();
    let r = test_client::decode_slow_response(&conn.unary(id).unwrap()).unwrap();
    assert!(r.has_timeout && r.timeout_ms == 5000, "{r:?}");
    let id = test_client::slow(&mut conn.client, &req, &none, None).unwrap();
    let r = test_client::decode_slow_response(&conn.unary(id).unwrap()).unwrap();
    assert!(!r.has_timeout, "{r:?}");
    ok(p, "grpc-timeout seen by the server (5 s), none without");

    // The server enforces it.
    let start = Instant::now();
    let req = sansio::SlowRequest { sleep_ms: 3000 };
    let id = test_client::slow(
        &mut conn.client,
        &req,
        &none,
        Some(Duration::from_millis(200)),
    )
    .unwrap();
    let e = conn.unary(id).unwrap_err();
    let elapsed = start.elapsed();
    assert!(
        matches!(e.code, Code::DeadlineExceeded | Code::Cancelled)
            && elapsed < Duration::from_millis(2000),
        "{e} after {elapsed:?}"
    );
    ok(
        p,
        &format!(
            "200 ms deadline enforced by the server ({:?}: {})",
            e.code, e.message
        ),
    );

    // Large messages both ways.
    let payload = random_payload(LARGE);
    let r = echo(&mut conn, "large", payload.clone());
    assert!(r.payload == payload);
    ok(p, &format!("large messages ({LARGE} bytes both ways)"));

    // Compression both ways: request compressed by the client (the server
    // reports grpc-encoding), response by tonic (counted on the socket).
    let mut cfg = config(addr);
    cfg.send_compressed = Some(Compression::Gzip);
    cfg.accept_compressed = vec![Compression::Gzip];
    let mut gz = Conn::connect(addr, cfg);
    let payload = vec![b'z'; LARGE];
    let r = echo(&mut gz, "gzip", payload.clone());
    assert!(r.payload == payload);
    assert_eq!(r.encoding, "gzip");
    assert!(
        gz.tx < LARGE / 10 && gz.rx < LARGE / 10,
        "tx {} rx {}",
        gz.tx,
        gz.rx
    );
    ok(
        p,
        &format!(
            "gzip both ways ({LARGE} bytes: sent {} received {} on the wire)",
            gz.tx, gz.rx
        ),
    );

    // (c) Concurrent calls on one connection: unary, server and client
    // streaming, interleaved.
    let mut unary = Vec::new();
    let mut counts = Vec::new();
    let mut sums = Vec::new();
    for i in 0..10 {
        sums.push(test_client::start_sum(&mut conn.client, &none, None).unwrap());
        let req = sansio::CountRequest { n: 50, size: 100 };
        counts.push(test_client::count(&mut conn.client, &req, &none, None).unwrap());
        let req = sansio::EchoRequest {
            text: format!("c{i}"),
            payload: vec![i as u8; 1000],
        };
        unary.push(test_client::echo(&mut conn.client, &req, &none, None).unwrap());
    }
    for round in 0..10 {
        for &id in &sums {
            test_client::send_sum_request(
                &mut conn.client,
                id,
                &sansio::SumRequest { value: round },
            )
            .unwrap();
        }
        conn.flush();
    }
    for &id in &sums {
        conn.client.close_send(id).unwrap();
    }
    for (i, id) in unary.into_iter().enumerate() {
        let r = test_client::decode_echo_response(&conn.unary(id).unwrap()).unwrap();
        assert_eq!(r.text, format!("c{i}"));
    }
    for id in counts {
        let o = conn.finish(id);
        assert!(o.status.is_ok() && o.messages.len() == 50, "{}", o.status);
    }
    for id in sums {
        let r = test_client::decode_sum_response(&conn.unary(id).unwrap()).unwrap();
        assert_eq!((r.sum, r.count), (45, 10));
    }
    ok(
        p,
        "30 concurrent calls on one connection (unary, server and client streaming)",
    );
}
