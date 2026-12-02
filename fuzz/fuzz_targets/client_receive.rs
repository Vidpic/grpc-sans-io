#![no_main]
//! Client: a few calls started, then arbitrary bytes from the "server"
//! after a valid SETTINGS frame, in chunks. The output must stay
//! well-formed.

use grpc_sans_io::{Client, ClientConfig, ClientEvent, Metadata};
use grpc_sans_io_fuzz::{OutputChecker, PREFACE, SETTINGS, chunks};
use libfuzzer_sys::fuzz_target;
use std::time::Duration;

fuzz_target!(|data: &[u8]| {
    let mut client = Client::new(ClientConfig::new("fuzz:50051"));
    let mut check = OutputChecker::default();
    let md = Metadata::new();
    // Streams 1 (unary), 3 (streaming, still sending), 5 (half-closed, no
    // message).
    let _ = client.unary("/a.B/Unary", &md, Some(Duration::from_secs(1)), b"hello");
    let streaming = client.start_call("/a.B/Stream", &md, None).unwrap();
    let _ = client.send_message(streaming, &[7; 100]);
    let empty = client.start_call("/a.B/Empty", &md, None).unwrap();
    let _ = client.close_send(empty);

    let out = client.pending_output().to_vec();
    client.advance_output(out.len());
    assert!(out.starts_with(PREFACE));
    check.push(&out[PREFACE.len()..]);

    client.receive(SETTINGS);
    for chunk in chunks(data) {
        client.receive(chunk);
        let mut n = 0;
        while let Some(event) = client.poll_event() {
            n += 1;
            assert!(n < 100_000, "event loop does not end");
            match event {
                ClientEvent::Message { stream, message } => {
                    if message.first() == Some(&0) {
                        client.cancel(stream);
                    } else if stream == streaming {
                        let _ = client.send_message(stream, &message);
                    }
                }
                ClientEvent::Headers { stream, .. } if stream == streaming => {
                    let _ = client.close_send(stream);
                }
                _ => {}
            }
        }
        let out = client.pending_output().to_vec();
        client.advance_output(out.len());
        check.push(&out);
        if client.is_closed() {
            break;
        }
    }
});
