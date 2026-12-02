#![no_main]
//! Server: arbitrary bytes after a valid preface and SETTINGS, in chunks.
//! Calls are answered (echo, then OK); the output must stay well-formed.

use grpc_sans_io::{Code, Server, ServerEvent, Status};
use grpc_sans_io_fuzz::{OutputChecker, PREFACE, SETTINGS, chunks};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let mut server = Server::new();
    let mut check = OutputChecker::default();
    let mut start = PREFACE.to_vec();
    start.extend_from_slice(SETTINGS);
    server.receive(&start);
    for chunk in chunks(data) {
        server.receive(chunk);
        let mut n = 0;
        while let Some(event) = server.poll_event() {
            n += 1;
            assert!(n < 100_000, "event loop does not end");
            match event {
                ServerEvent::Call(call) => {
                    if call.path.ends_with("/Fail") {
                        let _ = server.finish(call.stream, &Status::new(Code::Internal, "fail"));
                    }
                }
                ServerEvent::Message { stream, message } => {
                    let _ = server.send_message(stream, &message);
                }
                ServerEvent::HalfClose { stream } => {
                    let _ = server.finish(stream, &Status::ok());
                }
                ServerEvent::Aborted { .. } => {}
            }
        }
        let out = server.pending_output().to_vec();
        server.advance_output(out.len());
        check.push(&out);
        if server.is_closed() {
            break;
        }
    }
});
