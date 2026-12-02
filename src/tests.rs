//! End-to-end tests: [`Client`] against [`Server`] in memory, and
//! hand-built frames for the HTTP/2 edge cases.

use crate::hpack::{self, Decoder};
use crate::*;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::time::Duration;

// ---- Client <-> Server ------------------------------------------------------

/// Moves bytes both ways until neither side has anything to send.
fn pump(c: &mut Client, s: &mut Server) {
    loop {
        let a = c.pending_output().to_vec();
        c.advance_output(a.len());
        s.receive(&a);
        let b = s.pending_output().to_vec();
        s.advance_output(b.len());
        c.receive(&b);
        if a.is_empty() && b.is_empty() {
            return;
        }
    }
}

fn pair() -> (Client, Server) {
    pair_with(ServerConfig::default(), ClientConfig::new("test:50051"))
}

fn pair_with(sc: ServerConfig, cc: ClientConfig) -> (Client, Server) {
    let mut c = Client::new(cc);
    let mut s = Server::with_config(sc);
    pump(&mut c, &mut s);
    (c, s)
}

fn server_events(s: &mut Server) -> Vec<ServerEvent> {
    core::iter::from_fn(|| s.poll_event()).collect()
}

fn client_events(c: &mut Client) -> Vec<ClientEvent> {
    core::iter::from_fn(|| c.poll_event()).collect()
}

fn finished(events: &[ClientEvent]) -> (Status, Metadata) {
    events
        .iter()
        .find_map(|e| match e {
            ClientEvent::Finished {
                status, trailers, ..
            } => Some((status.clone(), trailers.clone())),
            _ => None,
        })
        .expect("Finished event")
}

fn messages_c(events: &[ClientEvent]) -> Vec<Vec<u8>> {
    events
        .iter()
        .filter_map(|e| match e {
            ClientEvent::Message { message, .. } => Some(message.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn unary_with_metadata() {
    let (mut c, mut s) = pair();
    let mut md = Metadata::new();
    md.insert("x-user", "alice").unwrap();
    md.insert_bin("x-token-bin", &[0, 1, 254, 255]).unwrap();
    let id = c
        .unary(
            "/pkg.Svc/Echo",
            &md,
            Some(Duration::from_millis(250)),
            b"ping",
        )
        .unwrap();
    pump(&mut c, &mut s);

    let ev = server_events(&mut s);
    assert_eq!(ev.len(), 3);
    let ServerEvent::Call(call) = &ev[0] else {
        panic!("{ev:?}")
    };
    assert_eq!(call.stream, id);
    assert_eq!(call.path, "/pkg.Svc/Echo");
    assert_eq!((call.service(), call.method()), ("pkg.Svc", "Echo"));
    assert_eq!(call.authority.as_deref(), Some("test:50051"));
    assert_eq!(call.metadata.get_str("x-user"), Some("alice"));
    assert_eq!(
        call.metadata.get_bin("x-token-bin"),
        Some(&[0, 1, 254, 255][..])
    );
    assert!(
        call.metadata
            .get_str("user-agent")
            .unwrap()
            .starts_with("grpc-sans-io/")
    );
    assert_eq!(call.timeout, Some(Duration::from_millis(250)));
    assert!(matches!(&ev[1], ServerEvent::Message { message, .. } if message == b"ping"));
    assert!(matches!(ev[2], ServerEvent::HalfClose { .. }));

    let mut headers = Metadata::new();
    headers.insert("x-server", "s1").unwrap();
    s.send_headers(id, &headers).unwrap();
    s.send_message(id, b"pong").unwrap();
    let mut trailers = Metadata::new();
    trailers.insert("x-cost", "3").unwrap();
    s.finish_with_trailers(id, &Status::ok(), &trailers)
        .unwrap();
    pump(&mut c, &mut s);

    let ev = client_events(&mut c);
    assert!(matches!(&ev[0], ClientEvent::Headers { metadata, .. }
        if metadata.get_str("x-server") == Some("s1")));
    assert_eq!(messages_c(&ev), [b"pong".to_vec()]);
    let (status, trailers) = finished(&ev);
    assert!(status.is_ok());
    assert_eq!(trailers.get_str("x-cost"), Some("3"));
    assert!(c.queued(id) == 0 && s.queued(id) == 0);
}

#[test]
fn error_is_trailers_only() {
    let (mut c, mut s) = pair();
    let id = c
        .unary("/pkg.Svc/Fail", &Metadata::new(), None, b"")
        .unwrap();
    pump(&mut c, &mut s);
    server_events(&mut s);
    s.respond(
        id,
        Err(Status::new(Code::FailedPrecondition, "not ready, 100% ✗")),
    )
    .unwrap();
    pump(&mut c, &mut s);
    let ev = client_events(&mut c);
    assert_eq!(ev.len(), 1, "{ev:?}");
    let (status, _) = finished(&ev);
    assert_eq!(status.code, Code::FailedPrecondition);
    assert_eq!(status.message, "not ready, 100% ✗");
}

#[test]
fn server_streaming() {
    let (mut c, mut s) = pair();
    let id = c
        .unary("/pkg.Svc/List", &Metadata::new(), None, b"n")
        .unwrap();
    pump(&mut c, &mut s);
    server_events(&mut s);
    for i in 0..200u32 {
        s.send_message(id, &i.to_be_bytes()).unwrap();
    }
    s.finish(id, &Status::ok()).unwrap();
    pump(&mut c, &mut s);
    let ev = client_events(&mut c);
    let got: Vec<Vec<u8>> = messages_c(&ev);
    let want: Vec<Vec<u8>> = (0..200u32).map(|i| i.to_be_bytes().to_vec()).collect();
    assert_eq!(got, want);
    assert!(finished(&ev).0.is_ok());
}

#[test]
fn client_streaming_and_bidi() {
    let (mut c, mut s) = pair();
    let id = c
        .start_call("/pkg.Svc/Chat", &Metadata::new(), None)
        .unwrap();
    for round in 0..20u8 {
        c.send_message(id, &[round]).unwrap();
        pump(&mut c, &mut s);
        for e in server_events(&mut s) {
            if let ServerEvent::Message { stream, message } = e {
                s.send_message(stream, &[message[0] * 2]).unwrap();
            }
        }
        pump(&mut c, &mut s);
        let ev = client_events(&mut c);
        assert_eq!(messages_c(&ev), [vec![round * 2]], "round {round}");
    }
    c.close_send(id).unwrap();
    pump(&mut c, &mut s);
    assert!(matches!(
        server_events(&mut s)[..],
        [ServerEvent::HalfClose { .. }]
    ));
    s.finish(id, &Status::ok()).unwrap();
    pump(&mut c, &mut s);
    assert!(finished(&client_events(&mut c)).0.is_ok());
}

#[test]
fn large_messages_respect_flow_control() {
    let (mut c, mut s) = pair();
    let big: Vec<u8> = (0..3_000_000u32).map(|i| (i % 253) as u8).collect();
    let id = c
        .unary("/pkg.Svc/Big", &Metadata::new(), None, &big)
        .unwrap();
    pump(&mut c, &mut s);
    let ev = server_events(&mut s);
    assert!(matches!(&ev[1], ServerEvent::Message { message, .. } if *message == big));

    // The reply exceeds every window: without the client taking messages,
    // the server has to stop.
    s.send_message(id, &big).unwrap();
    s.send_message(id, &big).unwrap();
    s.finish(id, &Status::ok()).unwrap();
    pump(&mut c, &mut s);
    assert!(s.queued(id) > 0, "server sent beyond the windows");
    // Taking the messages releases the window and the rest flows.
    let mut got = Vec::new();
    loop {
        let ev = client_events(&mut c);
        got.extend(ev);
        pump(&mut c, &mut s);
        if got
            .iter()
            .any(|e| matches!(e, ClientEvent::Finished { .. }))
        {
            break;
        }
    }
    assert_eq!(messages_c(&got), [big.clone(), big]);
    assert!(finished(&got).0.is_ok());
}

#[test]
fn cancel_reaches_the_server() {
    let (mut c, mut s) = pair();
    let id = c
        .start_call("/pkg.Svc/Watch", &Metadata::new(), None)
        .unwrap();
    pump(&mut c, &mut s);
    server_events(&mut s);
    c.cancel(id);
    pump(&mut c, &mut s);
    let ev = server_events(&mut s);
    assert!(
        matches!(&ev[..], [ServerEvent::Aborted { status, .. }] if status.code == Code::Cancelled)
    );
    assert_eq!(s.send_message(id, b"x"), Err(SendError::UnknownStream));
    assert!(client_events(&mut c).is_empty());
}

#[test]
fn oversized_request_is_out_of_range() {
    let sc = ServerConfig {
        max_message_size: 1000,
        ..ServerConfig::default()
    };
    let (mut c, mut s) = pair_with(sc, ClientConfig::new("t"));
    c.unary("/pkg.Svc/Big", &Metadata::new(), None, &[0; 1001])
        .unwrap();
    pump(&mut c, &mut s);
    let ev = server_events(&mut s);
    assert!(
        matches!(&ev[1], ServerEvent::Aborted { status, .. } if status.code == Code::OutOfRange)
    );
    let status = finished(&client_events(&mut c)).0;
    assert_eq!(status.code, Code::OutOfRange);
    assert_eq!(
        status.message,
        "Error, decoded message length too large: found 1001 bytes, the limit is: 1000 bytes"
    );
}

#[test]
fn compression_both_ways() {
    let sc = ServerConfig {
        accept_compressed: vec![Compression::Deflate],
        send_compressed: vec![Compression::Gzip],
        ..ServerConfig::default()
    };
    let mut cc = ClientConfig::new("t");
    cc.send_compressed = Some(Compression::Deflate);
    cc.accept_compressed = vec![Compression::Gzip];
    let (mut c, mut s) = pair_with(sc, cc);
    let msg = vec![42u8; 10_000];
    let id = c
        .unary("/pkg.Svc/Zip", &Metadata::new(), None, &msg)
        .unwrap();
    pump(&mut c, &mut s);
    let ev = server_events(&mut s);
    if cfg!(feature = "compression") {
        assert!(matches!(&ev[1], ServerEvent::Message { message, .. } if *message == msg));
        s.respond(id, Ok(&msg)).unwrap();
        pump(&mut c, &mut s);
        let ev = client_events(&mut c);
        assert_eq!(messages_c(&ev), [msg]);
        assert!(finished(&ev).0.is_ok());
    } else {
        // Deflate is not built in: the client sends it uncompressed.
        assert!(matches!(&ev[1], ServerEvent::Message { message, .. } if *message == msg));
    }
}

#[test]
fn too_many_streams_and_goaway() {
    let sc = ServerConfig {
        max_concurrent_streams: 2,
        ..ServerConfig::default()
    };
    let (mut c, mut s) = pair_with(sc, ClientConfig::new("t"));
    let a = c.start_call("/a/A", &Metadata::new(), None).unwrap();
    let _b = c.start_call("/a/B", &Metadata::new(), None).unwrap();
    assert_eq!(
        c.start_call("/a/C", &Metadata::new(), None),
        Err(StartError::TooManyStreams)
    );
    pump(&mut c, &mut s);
    server_events(&mut s);

    // Graceful shutdown: running calls finish, then the connection closes.
    s.shutdown();
    pump(&mut c, &mut s);
    assert!(!s.is_closed());
    assert_eq!(
        c.start_call("/a/D", &Metadata::new(), None),
        Err(StartError::Closed)
    );
    for id in [a, _b] {
        c.close_send(id).unwrap();
        s.respond(id, Ok(b"")).unwrap();
    }
    pump(&mut c, &mut s);
    assert!(s.is_closed() && c.is_closed());
}

// ---- Hand-built frames against the server -----------------------------------

const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

fn frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let mut f = Vec::new();
    crate::frame::write(&mut f, kind, flags, stream, payload);
    f
}

#[derive(Debug)]
struct Frame {
    kind: u8,
    flags: u8,
    stream: u32,
    payload: Vec<u8>,
}

fn take(out: &mut Vec<u8>) -> Vec<Frame> {
    let mut frames = Vec::new();
    let mut o = &out[..];
    while !o.is_empty() {
        let len = u32::from_be_bytes([0, o[0], o[1], o[2]]) as usize;
        frames.push(Frame {
            kind: o[3],
            flags: o[4],
            stream: u32::from_be_bytes([o[5], o[6], o[7], o[8]]),
            payload: o[9..9 + len].to_vec(),
        });
        o = &o[9 + len..];
    }
    out.clear();
    frames
}

fn output(conn: &mut UnaryServer) -> Vec<Frame> {
    let mut out = conn.pending_output().to_vec();
    conn.advance_output(out.len());
    take(&mut out)
}

fn request_headers(path: &str) -> Vec<u8> {
    let mut h = Vec::new();
    hpack::encode_indexed(&mut h, 3); // :method POST
    hpack::encode_indexed(&mut h, 6); // :scheme http
    hpack::encode_literal_indexed_name(&mut h, 4, path.as_bytes()); // :path
    hpack::encode_literal_indexed_name(&mut h, 1, b"192.168.178.20:50051"); // :authority
    hpack::encode_literal_indexed_name(&mut h, 31, b"application/grpc");
    hpack::encode_literal(&mut h, b"te", b"trailers");
    h
}

fn grpc_message(msg: &[u8]) -> Vec<u8> {
    let mut d = vec![0];
    d.extend_from_slice(&(msg.len() as u32).to_be_bytes());
    d.extend_from_slice(msg);
    d
}

fn headers_of(dec: &mut Decoder, f: &Frame) -> Vec<(String, String)> {
    let mut out = Vec::new();
    dec.decode(&f.payload, |n, v| {
        out.push((
            String::from_utf8(n.to_vec()).unwrap(),
            String::from_utf8(v.to_vec()).unwrap(),
        ))
    })
    .unwrap();
    out
}

fn has(h: &[(String, String)], name: &str, value: &str) -> bool {
    h.iter().any(|(n, v)| n == name && v == value)
}

/// Opens a connection and completes the SETTINGS exchange.
fn connected() -> UnaryServer {
    let mut conn = UnaryServer::new();
    let mut input = PREFACE.to_vec();
    input.extend(frame(0x4, 0, 0, &[]));
    conn.receive(&input);
    let frames = output(&mut conn);
    assert_eq!((frames[0].kind, frames[0].flags), (0x4, 0)); // SETTINGS
    assert_eq!(frames[1].kind, 0x8); // connection WINDOW_UPDATE
    assert_eq!((frames[2].kind, frames[2].flags), (0x4, 0x1)); // ACK
    conn
}

/// The error code of the GOAWAY the connection sent, if any.
fn goaway_code(frames: &[Frame]) -> Option<u32> {
    frames
        .iter()
        .find(|f| f.kind == 0x7)
        .map(|f| u32::from_be_bytes(f.payload[4..8].try_into().unwrap()))
}

fn rst_code(frames: &[Frame], stream: u32) -> Option<u32> {
    frames
        .iter()
        .find(|f| f.kind == 0x3 && f.stream == stream)
        .map(|f| u32::from_be_bytes(f.payload[..4].try_into().unwrap()))
}

/// Found by fuzzing (codec): a value with a leading or trailing space was
/// accepted and sent, and the server then reset the call as malformed.
#[test]
fn metadata_rejects_values_the_peer_would_reject() {
    let mut md = Metadata::new();
    for bad in [" ", " a", "a ", "a\tb"] {
        assert_eq!(
            md.insert("x-k", bad),
            Err(MetadataError::InvalidValue),
            "{bad:?}"
        );
    }
    md.insert("x-k", "a b").unwrap();
    md.insert("x-k", "").unwrap();
}

#[test]
fn unary_call_round_trip() {
    let mut conn = connected();
    // Headers and data in separate receive calls, the data split mid-frame.
    conn.receive(&frame(0x1, 0x4, 1, &request_headers("/test.Test/Echo")));
    let data = frame(
        0x0,
        0x1,
        1,
        &grpc_message(&[0x09, 0, 0, 0, 0, 0, 0, 0xE0, 0x3F]),
    );
    conn.receive(&data[..7]);
    assert!(conn.poll_request().is_none());
    conn.receive(&data[7..]);

    let req = conn.poll_request().expect("request");
    assert_eq!(req.stream_id, 1);
    assert_eq!(req.path, "/test.Test/Echo");
    assert_eq!(req.message, [0x09, 0, 0, 0, 0, 0, 0, 0xE0, 0x3F]);
    output(&mut conn);

    conn.respond(1, Ok(&[0x08, 0x01]));
    let frames = output(&mut conn);
    let mut dec = Decoder::new(4096);
    assert_eq!(frames.len(), 3);
    assert_eq!((frames[0].kind, frames[0].flags), (0x1, 0x4));
    let h = headers_of(&mut dec, &frames[0]);
    assert!(has(&h, ":status", "200"));
    assert!(has(&h, "content-type", "application/grpc"));
    assert_eq!(frames[1].kind, 0x0);
    assert_eq!(frames[1].payload, grpc_message(&[0x08, 0x01]));
    assert_eq!((frames[2].kind, frames[2].flags), (0x1, 0x5));
    assert_eq!(
        headers_of(&mut dec, &frames[2]),
        [("grpc-status".into(), "0".into())]
    );
}

#[test]
fn headers_split_over_continuation() {
    let mut conn = connected();
    let block = request_headers("/test.Test/Echo");
    let (a, b) = block.split_at(10);
    let mut input = frame(0x1, 0x0, 1, a);
    input.extend(frame(0x9, 0x4, 1, b));
    input.extend(frame(0x0, 0x1, 1, &grpc_message(&[])));
    conn.receive(&input);
    assert_eq!(conn.poll_request().unwrap().path, "/test.Test/Echo");
}

#[test]
fn ping_is_acked() {
    let mut conn = connected();
    conn.receive(&frame(0x6, 0, 0, b"12345678"));
    let frames = output(&mut conn);
    assert_eq!((frames[0].kind, frames[0].flags), (0x6, 0x1));
    assert_eq!(frames[0].payload, b"12345678");
}

#[test]
fn bad_preface_goes_away() {
    let mut conn = UnaryServer::new();
    output(&mut conn);
    conn.receive(b"GET / HTTP/1.1\r\n\r\n");
    assert!(conn.is_closed());
    assert_eq!(goaway_code(&output(&mut conn)), Some(0x1));
}

#[test]
fn compressed_message_without_encoding_is_rejected() {
    let mut conn = connected();
    let mut msg = grpc_message(&[1, 2, 3]);
    msg[0] = 1;
    let mut input = frame(0x1, 0x4, 1, &request_headers("/test.Test/Echo"));
    input.extend(frame(0x0, 0x1, 1, &msg));
    conn.receive(&input);
    assert!(conn.poll_request().is_none());
    let frames = output(&mut conn);
    let h = headers_of(
        &mut Decoder::new(4096),
        frames.iter().find(|f| f.kind == 1).unwrap(),
    );
    assert!(has(&h, "grpc-status", "13"));
}

#[test]
fn unsupported_encoding_is_unimplemented() {
    let mut conn = connected();
    let mut h = request_headers("/test.Test/Echo");
    hpack::encode_literal(&mut h, b"grpc-encoding", b"snappy");
    conn.receive(&frame(0x1, 0x4, 1, &h));
    let frames = output(&mut conn);
    let h = headers_of(&mut Decoder::new(4096), &frames[0]);
    assert!(has(&h, "grpc-status", "12"));
    assert!(has(
        &h,
        "grpc-message",
        "Content%20is%20compressed%20with%20%60snappy%60%20which%20isn't%20supported"
    ));
    assert!(has(&h, "grpc-accept-encoding", "identity"));
}

#[test]
fn compressed_requests_need_accept_compressed() {
    // gzip is known, but the server does not accept it (tonic's default).
    let mut cc = ClientConfig::new("t");
    cc.send_compressed = Some(Compression::Gzip);
    let (mut c, mut s) = pair_with(ServerConfig::default(), cc);
    c.unary("/a/b", &Metadata::new(), None, b"x").unwrap();
    pump(&mut c, &mut s);
    if cfg!(feature = "compression") {
        let status = finished(&client_events(&mut c)).0;
        assert_eq!(status.code, Code::Unimplemented);
        assert_eq!(
            status.message,
            "Content is compressed with `gzip` which isn't supported"
        );
    } else {
        // Without the feature the client cannot compress and sends plain.
        assert!(server_events(&mut s).len() == 3);
    }
}

#[test]
fn non_grpc_requests_get_http_errors() {
    let mut conn = connected();
    let mut get = Vec::new();
    hpack::encode_indexed(&mut get, 2); // :method GET
    hpack::encode_indexed(&mut get, 6);
    hpack::encode_indexed(&mut get, 4); // :path /
    conn.receive(&frame(0x1, 0x5, 1, &get));
    let mut dec = Decoder::new(4096);
    let frames = output(&mut conn);
    assert!(has(&headers_of(&mut dec, &frames[0]), ":status", "405"));
    assert_eq!((frames[0].kind, frames[0].flags & 0x1), (0x1, 0));
    assert_eq!((frames[1].kind, frames[1].flags), (0x0, 0x1));
    assert_eq!(frames.len(), 2);

    let mut json = Vec::new();
    hpack::encode_indexed(&mut json, 3);
    hpack::encode_indexed(&mut json, 6);
    hpack::encode_literal_indexed_name(&mut json, 4, b"/x/y");
    hpack::encode_literal_indexed_name(&mut json, 31, b"application/json");
    conn.receive(&frame(0x1, 0x5, 3, &json));
    let frames = output(&mut conn);
    assert!(has(&headers_of(&mut dec, &frames[0]), ":status", "415"));
}

/// A request answered with an HTTP error before it ended is not reset: the
/// rest of it is still read and checked (h2spec 5.1, 6.9.1, 8.1, 8.1.2).
#[test]
fn rejected_request_stays_open_until_the_client_ends_it() {
    let get = || {
        let mut h = Vec::new();
        hpack::encode_indexed(&mut h, 2); // :method GET
        hpack::encode_indexed(&mut h, 6);
        hpack::encode_indexed(&mut h, 4);
        h
    };
    // Data is dropped and credited, no RST_STREAM(NO_ERROR); END_STREAM
    // closes the stream.
    let mut conn = connected();
    conn.receive(&frame(0x1, 0x4, 1, &get()));
    output(&mut conn);
    conn.receive(&frame(0x0, 0x0, 1, b"body"));
    conn.receive(&frame(0x0, 0x1, 1, b"more"));
    assert_eq!(rst_code(&output(&mut conn), 1), None);
    conn.receive(&frame(0x0, 0x1, 1, b"late"));
    assert_eq!(rst_code(&output(&mut conn), 1), Some(0x5));

    // A second HEADERS block without END_STREAM; trailers with a
    // pseudo-header.
    for (trailers, flags) in [(Vec::new(), 0x4), (get(), 0x5)] {
        let mut conn = connected();
        conn.receive(&frame(0x1, 0x4, 1, &get()));
        output(&mut conn);
        conn.receive(&frame(0x1, flags, 1, &trailers));
        assert_eq!(rst_code(&output(&mut conn), 1), Some(0x1));
    }

    // content-length that the data does not match.
    let mut conn = connected();
    let mut h = get();
    hpack::encode_literal(&mut h, b"content-length", b"1");
    conn.receive(&frame(0x1, 0x4, 1, &h));
    output(&mut conn);
    conn.receive(&frame(0x0, 0x1, 1, b"too long"));
    assert_eq!(rst_code(&output(&mut conn), 1), Some(0x1));

    // Stream-level flow control still applies (window overflow).
    let mut conn = connected();
    conn.receive(&frame(0x1, 0x4, 1, &get()));
    output(&mut conn);
    conn.receive(&frame(0x8, 0, 1, &0x7FFF_FFFFu32.to_be_bytes()));
    assert_eq!(rst_code(&output(&mut conn), 1), Some(0x3));

    // The open request counts against SETTINGS_MAX_CONCURRENT_STREAMS.
    let mut conn = UnaryServer::with_config(ServerConfig {
        max_concurrent_streams: 1,
        ..ServerConfig::default()
    });
    let mut input = PREFACE.to_vec();
    input.extend(frame(0x4, 0, 0, &[]));
    input.extend(frame(0x1, 0x4, 1, &get()));
    input.extend(frame(0x1, 0x4, 3, &get()));
    conn.receive(&input);
    assert_eq!(rst_code(&output(&mut conn), 3), Some(0x7));
}

#[test]
fn malformed_headers_reset_the_stream() {
    for bad in [
        &[(b"X-Upper".as_slice(), b"1".as_slice())][..],
        &[(b"connection", b"close")],
        &[(b"te", b"gzip")],
        &[(b":unknown", b"x")],
    ] {
        let mut conn = connected();
        let mut h = request_headers("/a/b");
        for (n, v) in bad {
            hpack::encode_literal(&mut h, n, v);
        }
        conn.receive(&frame(0x1, 0x5, 1, &h));
        let frames = output(&mut conn);
        assert_eq!(rst_code(&frames, 1), Some(0x1), "{bad:?}");
        assert!(!conn.is_closed());
    }
    // A pseudo-header after a regular one; a missing :path.
    let mut conn = connected();
    let mut h = request_headers("/a/b");
    hpack::encode_indexed(&mut h, 2);
    conn.receive(&frame(0x1, 0x5, 1, &h));
    assert_eq!(rst_code(&output(&mut conn), 1), Some(0x1));
    let mut h = Vec::new();
    hpack::encode_indexed(&mut h, 3);
    hpack::encode_indexed(&mut h, 6);
    conn.receive(&frame(0x1, 0x5, 3, &h));
    assert_eq!(rst_code(&output(&mut conn), 3), Some(0x1));
}

#[test]
fn connection_errors() {
    type Case = (&'static str, Vec<u8>, u32);
    let cases: Vec<Case> = vec![
        ("DATA on idle stream", frame(0x0, 0x1, 1, b"x"), 0x1),
        ("DATA on stream 0", frame(0x0, 0, 0, b"x"), 0x1),
        (
            "HEADERS on even stream",
            frame(0x1, 0x5, 2, &request_headers("/a/b")),
            0x1,
        ),
        ("SETTINGS on a stream", frame(0x4, 0, 1, &[]), 0x1),
        ("SETTINGS bad length", frame(0x4, 0, 0, &[0, 3, 0]), 0x6),
        ("SETTINGS ack with payload", frame(0x4, 1, 0, &[0; 6]), 0x6),
        (
            "window too large",
            frame(0x4, 0, 0, &[0, 4, 0x80, 0, 0, 0]),
            0x3,
        ),
        (
            "frame size too small",
            frame(0x4, 0, 0, &[0, 5, 0, 0, 0x10, 0]),
            0x1,
        ),
        ("ENABLE_PUSH 2", frame(0x4, 0, 0, &[0, 2, 0, 0, 0, 2]), 0x1),
        ("PING bad length", frame(0x6, 0, 0, &[0; 7]), 0x6),
        ("PING on a stream", frame(0x6, 0, 1, &[0; 8]), 0x1),
        ("WINDOW_UPDATE 0", frame(0x8, 0, 0, &[0; 4]), 0x1),
        (
            "WINDOW_UPDATE overflow",
            frame(0x8, 0, 0, &0x7FFF_FFFFu32.to_be_bytes()),
            0x3,
        ),
        ("CONTINUATION alone", frame(0x9, 0x4, 1, &[]), 0x1),
        ("RST_STREAM on idle", frame(0x3, 0, 5, &[0; 4]), 0x1),
        ("PUSH_PROMISE", frame(0x5, 0x4, 1, &[0; 4]), 0x1),
        (
            "HPACK garbage",
            frame(0x1, 0x5, 1, &[0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]),
            0x9,
        ),
        (
            "oversized frame",
            {
                let mut f = frame(0x0, 0, 1, &[]);
                f[0] = 0x01; // 65536 bytes
                f
            },
            0x6,
        ),
    ];
    for (name, input, code) in cases {
        let mut conn = connected();
        conn.receive(&input);
        assert_eq!(goaway_code(&output(&mut conn)), Some(code), "{name}");
        assert!(conn.is_closed(), "{name}");
    }
}

#[test]
fn first_frame_must_be_settings() {
    let mut conn = UnaryServer::new();
    output(&mut conn);
    let mut input = PREFACE.to_vec();
    input.extend(frame(0x6, 0, 0, &[0; 8]));
    conn.receive(&input);
    assert_eq!(goaway_code(&output(&mut conn)), Some(0x1));
}

#[test]
fn stream_states() {
    // HEADERS after END_STREAM on a half-closed stream.
    let mut conn = connected();
    conn.receive(&frame(0x1, 0x4, 1, &request_headers("/a/b")));
    conn.receive(&frame(0x0, 0x1, 1, &grpc_message(b"")));
    output(&mut conn);
    conn.receive(&frame(0x0, 0x1, 1, b"x"));
    assert_eq!(rst_code(&output(&mut conn), 1), Some(0x5));

    // A lower stream id after a higher one.
    let mut conn = connected();
    conn.receive(&frame(0x1, 0x4, 5, &request_headers("/a/b")));
    conn.receive(&frame(0x1, 0x4, 3, &request_headers("/a/b")));
    assert_eq!(goaway_code(&output(&mut conn)), Some(0x1));

    // DATA beyond the stream window: messages the application does not
    // take are not credited back, so the client has to stop.
    let mut server = Server::new();
    let mut input = PREFACE.to_vec();
    input.extend(frame(0x4, 0, 0, &[]));
    input.extend(frame(0x1, 0x4, 1, &request_headers("/a/b")));
    server.receive(&input);
    let msg = grpc_message(&[0; 16_379]); // one 16 KiB frame each
    // Credit stops once a window (1 MiB) of messages waits; the client may
    // then use what is left of the window, and no more.
    let mut sent = 0;
    let refused = loop {
        sent += 1;
        assert!(sent <= 160, "never held back");
        server.receive(&frame(0x0, 0, 1, &msg));
        let mut out = server.pending_output().to_vec();
        server.advance_output(out.len());
        let frames = take(&mut out);
        // With equal stream and connection windows (hyper's defaults) the
        // connection window runs out at the same frame.
        if let Some(code) = rst_code(&frames, 1).or(goaway_code(&frames)) {
            break code;
        }
    };
    assert_eq!(refused, 0x3);
    assert!(sent > 64, "held back too early ({sent})");

    // Self-dependency in a PRIORITY frame.
    let mut conn = connected();
    conn.receive(&frame(0x2, 0, 1, &[0, 0, 0, 1, 16]));
    assert_eq!(rst_code(&output(&mut conn), 1), Some(0x1));
}

#[test]
fn padding_and_priority_are_stripped() {
    let mut conn = connected();
    let block = request_headers("/a/b");
    let mut p = vec![3u8]; // pad length
    p.extend_from_slice(&[0, 0, 0, 0, 16]); // priority
    p.extend_from_slice(&block);
    p.extend_from_slice(&[0, 0, 0]);
    conn.receive(&frame(0x1, 0x4 | 0x8 | 0x20, 1, &p));
    let mut d = vec![2u8];
    d.extend(grpc_message(b"hi"));
    d.extend_from_slice(&[0, 0]);
    conn.receive(&frame(0x0, 0x1 | 0x8, 1, &d));
    let req = conn.poll_request().unwrap();
    assert_eq!(
        (req.path.as_str(), req.message.as_slice()),
        ("/a/b", &b"hi"[..])
    );
}

#[test]
fn refused_beyond_max_concurrent_streams() {
    let mut conn = UnaryServer::with_config(ServerConfig {
        max_concurrent_streams: 1,
        ..ServerConfig::default()
    });
    let mut input = PREFACE.to_vec();
    input.extend(frame(0x4, 0, 0, &[]));
    input.extend(frame(0x1, 0x4, 1, &request_headers("/a/b")));
    input.extend(frame(0x1, 0x4, 3, &request_headers("/a/b")));
    conn.receive(&input);
    assert_eq!(rst_code(&output(&mut conn), 3), Some(0x7));
}

#[test]
fn small_peer_window_splits_data() {
    let mut conn = connected();
    // Client window 10 bytes per stream.
    conn.receive(&frame(0x4, 0, 0, &[0, 4, 0, 0, 0, 10]));
    conn.receive(&frame(0x1, 0x4, 1, &request_headers("/a/b")));
    conn.receive(&frame(0x0, 0x1, 1, &grpc_message(b"")));
    conn.poll_request().unwrap();
    output(&mut conn);
    conn.respond(1, Ok(&[7; 20]));
    let frames = output(&mut conn);
    let data: Vec<&Frame> = frames.iter().filter(|f| f.kind == 0).collect();
    assert_eq!(data.len(), 1);
    assert_eq!(data[0].payload.len(), 10);
    assert!(
        frames.iter().all(|f| f.flags & 0x1 == 0),
        "trailers must wait"
    );
    conn.receive(&frame(0x8, 0, 1, &100u32.to_be_bytes()));
    let frames = output(&mut conn);
    assert_eq!(frames[0].payload.len(), 15);
    assert_eq!((frames[1].kind, frames[1].flags), (0x1, 0x5));
}

// ---- Hand-built frames against the client -----------------------------------

#[test]
fn client_maps_http_errors_and_goaway() {
    let mut c = Client::new(ClientConfig::new("t"));
    let mut out = c.pending_output().to_vec();
    c.advance_output(out.len());
    assert!(out.starts_with(PREFACE));
    out.clear();
    c.receive(&frame(0x4, 0, 0, &[]));

    let a = c.unary("/a/A", &Metadata::new(), None, b"").unwrap();
    let b = c.unary("/a/B", &Metadata::new(), None, b"").unwrap();
    let d = c.unary("/a/D", &Metadata::new(), None, b"").unwrap();
    // 503 for A, GOAWAY covering only A and B.
    let mut h = Vec::new();
    hpack::encode_indexed(&mut h, 14); // :status 500
    c.receive(&frame(0x1, 0x5, a, &h));
    let mut g = b.to_be_bytes().to_vec();
    g.extend_from_slice(&0u32.to_be_bytes());
    c.receive(&frame(0x7, 0, 0, &g));
    let ev = client_events(&mut c);
    let status_of = |id| {
        ev.iter()
            .find_map(|e| match e {
                ClientEvent::Finished { stream, status, .. } if *stream == id => Some(status.code),
                _ => None,
            })
            .unwrap()
    };
    assert_eq!(status_of(a), Code::Unknown);
    assert_eq!(status_of(d), Code::Internal);
    let message_of = |id| {
        ev.iter()
            .find_map(|e| match e {
                ClientEvent::Finished { stream, status, .. } if *stream == id => {
                    Some(status.message.clone())
                }
                _ => None,
            })
            .unwrap()
    };
    assert_eq!(
        message_of(a),
        "grpc-status header missing, mapped from HTTP status code 500"
    );
    assert_eq!(
        message_of(d),
        "h2 protocol error: connection error received: not a result of an error"
    );
    assert!(!c.is_closed());
    // B's trailers-only reply.
    let mut h = Vec::new();
    hpack::encode_indexed(&mut h, 8);
    hpack::encode_literal_indexed_name(&mut h, 31, b"application/grpc");
    hpack::encode_literal(&mut h, b"grpc-status", b"5");
    c.receive(&frame(0x1, 0x5, b, &h));
    let ev = client_events(&mut c);
    assert_eq!(finished(&ev).0.code, Code::NotFound);
    assert!(c.is_closed());
}

// ---- tonic behavior ------------------------------------------------------------

#[test]
fn server_deadline_like_tonic() {
    let ms = Duration::from_millis;
    let (mut c, mut s) = pair();
    s.handle_timeout(ms(1000));
    let slow = c
        .unary("/a/Slow", &Metadata::new(), Some(ms(100)), b"")
        .unwrap();
    let streaming = c
        .unary("/a/List", &Metadata::new(), Some(ms(100)), b"")
        .unwrap();
    let none = c.unary("/a/Free", &Metadata::new(), None, b"").unwrap();
    pump(&mut c, &mut s);
    server_events(&mut s);
    assert_eq!(s.next_timeout(), Some(ms(1100)));
    // A response that started streaming is no longer covered.
    s.send_message(streaming, b"first").unwrap();
    s.handle_timeout(ms(1099));
    assert!(server_events(&mut s).is_empty());
    s.handle_timeout(ms(1100));
    let ev = server_events(&mut s);
    assert!(matches!(&ev[..], [ServerEvent::Aborted { stream, status }]
        if *stream == slow && *status == Status::timeout_expired()));
    assert_eq!(s.respond(slow, Ok(b"late")), Err(SendError::UnknownStream));
    pump(&mut c, &mut s);
    let ev = client_events(&mut c);
    let (status, _) = finished(&ev);
    assert_eq!(
        (status.code, status.message.as_str()),
        (Code::Cancelled, "Timeout expired")
    );
    assert!(s.respond(none, Ok(b"")).is_ok());
    s.finish(streaming, &Status::ok()).unwrap();

    // ServerConfig::timeout caps the client's deadline.
    let sc = ServerConfig {
        timeout: Some(ms(50)),
        ..ServerConfig::default()
    };
    let (mut c, mut s) = pair_with(sc, ClientConfig::new("t"));
    c.unary("/a/Slow", &Metadata::new(), Some(ms(100)), b"")
        .unwrap();
    pump(&mut c, &mut s);
    assert_eq!(s.next_timeout(), Some(ms(50)));
}

#[test]
fn client_deadline_like_tonic() {
    let ms = Duration::from_millis;
    let mut cc = ClientConfig::new("t");
    cc.timeout = Some(ms(300));
    let (mut c, mut s) = pair_with(ServerConfig::default(), cc);
    let a = c
        .unary("/a/A", &Metadata::new(), Some(ms(100)), b"")
        .unwrap();
    let b = c.unary("/a/B", &Metadata::new(), None, b"").unwrap();
    pump(&mut c, &mut s);
    server_events(&mut s);
    assert_eq!(c.next_timeout(), Some(ms(100)));
    s.send_headers(b, &Metadata::new()).unwrap();
    pump(&mut c, &mut s);
    client_events(&mut c);
    c.handle_timeout(ms(500));
    let ev = client_events(&mut c);
    assert_eq!(ev.len(), 1, "{ev:?}");
    assert!(
        matches!(&ev[0], ClientEvent::Finished { stream, status, .. }
        if *stream == a && *status == Status::timeout_expired())
    );
    pump(&mut c, &mut s);
    assert!(
        matches!(&server_events(&mut s)[..], [ServerEvent::Aborted { status, .. }]
        if status.code == Code::Cancelled)
    );
}

#[test]
fn status_details_and_message_encoding() {
    let (mut c, mut s) = pair();
    let id = c.unary("/a/b", &Metadata::new(), None, b"").unwrap();
    pump(&mut c, &mut s);
    server_events(&mut s);
    let status = Status::with_details(Code::Aborted, "why? <\"#%`{}>", vec![0, 1, 2, 250]);
    s.finish(id, &status).unwrap();
    let mut out = s.pending_output().to_vec();
    let frames = take(&mut out);
    let h = headers_of(&mut Decoder::new(4096), &frames[0]);
    assert!(has(&h, "grpc-message", "why%3F%20%3C%22%23%25%60%7B%7D%3E"));
    assert!(has(&h, "grpc-status-details-bin", "AAEC+g"));
    assert!(!h.iter().any(|(n, _)| n == "grpc-accept-encoding"));
    pump(&mut c, &mut s);
    assert_eq!(finished(&client_events(&mut c)).0, status);
}

#[test]
fn unary_rules_like_tonic() {
    // Extra request messages are ignored; none at all is an error.
    let mut c = Client::new(ClientConfig::new("t"));
    let id = c.start_call("/a/b", &Metadata::new(), None).unwrap();
    c.send_message(id, b"one").unwrap();
    c.send_message(id, b"two").unwrap();
    c.close_send(id).unwrap();
    let empty = c.start_call("/a/c", &Metadata::new(), None).unwrap();
    c.close_send(empty).unwrap();
    let mut conn = UnaryServer::new();
    // Drive the unary UnaryServer with the client's bytes.
    loop {
        let a = c.pending_output().to_vec();
        c.advance_output(a.len());
        conn.receive(&a);
        let b = conn.pending_output().to_vec();
        conn.advance_output(b.len());
        c.receive(&b);
        if a.is_empty() && b.is_empty() {
            break;
        }
    }
    let req = conn.poll_request().unwrap();
    assert_eq!((req.stream_id, req.message.as_slice()), (id, &b"one"[..]));
    assert!(conn.poll_request().is_none());
    let ev = client_events(&mut c);
    let status = ev
        .iter()
        .find_map(|e| match e {
            ClientEvent::Finished { stream, status, .. } if *stream == empty => Some(status),
            _ => None,
        })
        .unwrap();
    assert_eq!(*status, Status::internal("Missing request message."));
}

#[test]
fn client_takes_200_without_trailers_as_ok() {
    let mut c = Client::new(ClientConfig::new("t"));
    c.receive(&frame(0x4, 0, 0, &[]));
    let id = c.unary("/a/A", &Metadata::new(), None, b"").unwrap();
    let mut h = Vec::new();
    hpack::encode_indexed(&mut h, 8);
    hpack::encode_literal_indexed_name(&mut h, 31, b"application/grpc");
    c.receive(&frame(0x1, 0x4, id, &h));
    c.receive(&frame(0x0, 0x1, id, &grpc_message(b"hi")));
    let ev = client_events(&mut c);
    assert_eq!(messages_c(&ev), [b"hi".to_vec()]);
    assert!(finished(&ev).0.is_ok());
}
