#![no_main]
//! Client against server in memory: arbitrary messages, metadata and
//! compression settings must arrive unchanged in both directions.

use grpc_sans_io::{
    Client, ClientConfig, ClientEvent, Code, Compression, Metadata, Server, ServerConfig,
    ServerEvent,
};
use libfuzzer_sys::fuzz_target;

fn pump(c: &mut Client, s: &mut Server, server_events: &mut Vec<ServerEvent>) {
    for _ in 0..10_000 {
        let a = c.pending_output().to_vec();
        c.advance_output(a.len());
        s.receive(&a);
        while let Some(e) = s.poll_event() {
            match e {
                ServerEvent::Message { stream, message } => {
                    let _ = s.send_message(stream, &message);
                    server_events.push(ServerEvent::Message { stream, message });
                }
                ServerEvent::HalfClose { stream } => {
                    let _ = s.finish(stream, &grpc_sans_io::Status::ok());
                    server_events.push(ServerEvent::HalfClose { stream });
                }
                e => server_events.push(e),
            }
        }
        let b = s.pending_output().to_vec();
        s.advance_output(b.len());
        c.receive(&b);
        if a.is_empty() && b.is_empty() {
            return;
        }
    }
    panic!("connection does not settle");
}

fn compression(b: u8) -> Compression {
    match b % 3 {
        0 => Compression::Identity,
        1 => Compression::Gzip,
        _ => Compression::Deflate,
    }
}

fuzz_target!(|data: &[u8]| {
    let Some((&flags, rest)) = data.split_first() else {
        return;
    };
    let mut cc = ClientConfig::new("fuzz");
    let all = vec![Compression::Gzip, Compression::Deflate];
    cc.send_compressed = Some(compression(flags));
    cc.accept_compressed = all.clone();
    let sc = ServerConfig {
        accept_compressed: all,
        send_compressed: vec![compression(flags >> 2)],
        ..ServerConfig::default()
    };
    // Messages separated by 0xFE; a metadata value from the first one.
    let messages: Vec<&[u8]> = rest.split(|&b| b == 0xFE).take(8).collect();
    let mut md = Metadata::new();
    let ascii = messages[0].iter().all(|&b| (0x20..0x7F).contains(&b));
    let ascii_ok = ascii
        && md
            .insert("x-fuzz", core::str::from_utf8(messages[0]).unwrap())
            .is_ok();
    md.insert_bin("x-fuzz-bin", messages[0]).unwrap();

    let mut c = Client::new(cc);
    let mut s = Server::with_config(sc);
    let mut sev = Vec::new();
    pump(&mut c, &mut s, &mut sev);
    let id = c.start_call("/fuzz.F/Echo", &md, None).unwrap();
    for m in &messages {
        c.send_message(id, m).unwrap();
    }
    c.close_send(id).unwrap();
    pump(&mut c, &mut s, &mut sev);

    let call = sev
        .iter()
        .find_map(|e| match e {
            ServerEvent::Call(call) => Some(call),
            _ => None,
        })
        .expect("call arrives");
    assert_eq!(call.metadata.get_bin("x-fuzz-bin"), Some(messages[0]));
    if ascii_ok {
        assert_eq!(call.metadata.get_str("x-fuzz"), md.get_str("x-fuzz"));
    }
    let received: Vec<&[u8]> = sev
        .iter()
        .filter_map(|e| match e {
            ServerEvent::Message { message, .. } => Some(&message[..]),
            _ => None,
        })
        .collect();
    assert_eq!(received, messages);

    let mut echoed = Vec::new();
    let mut status = None;
    while let Some(e) = c.poll_event() {
        match e {
            ClientEvent::Message { message, .. } => echoed.push(message),
            ClientEvent::Finished { status: st, .. } => status = Some(st),
            ClientEvent::Headers { .. } => {}
        }
    }
    assert_eq!(status.expect("finished").code, Code::Ok);
    assert_eq!(echoed, messages);
});
