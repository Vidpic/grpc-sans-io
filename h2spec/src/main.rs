//! TCP server for h2spec: serves each connection with `grpc_sans_io::Server`
//! on its own thread and answers every call with an echo and `OK`.
//!
//! Usage: `grpc-sans-io-h2spec [ADDR]` (or `H2SPEC_ADDR`), default 127.0.0.1:8080.

use grpc_sans_io::{Server, ServerEvent, Status};
use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::time::Duration;

fn main() {
    let addr = std::env::args()
        .nth(1)
        .or_else(|| std::env::var("H2SPEC_ADDR").ok())
        .unwrap_or_else(|| "127.0.0.1:8080".into());
    let listener = TcpListener::bind(&addr).expect("bind");
    eprintln!("h2spec harness listening on {addr}");
    for conn in listener.incoming() {
        match conn {
            Ok(sock) => {
                std::thread::spawn(move || {
                    if let Err(e) = serve(sock) {
                        eprintln!("connection: {e}");
                    }
                });
            }
            Err(e) => eprintln!("accept: {e}"),
        }
    }
}

fn flush(server: &mut Server, sock: &mut TcpStream) -> std::io::Result<()> {
    let out = server.pending_output();
    if !out.is_empty() {
        sock.write_all(out)?;
        let n = out.len();
        server.advance_output(n);
    }
    Ok(())
}

fn serve(mut sock: TcpStream) -> std::io::Result<()> {
    sock.set_nodelay(true)?;
    sock.set_read_timeout(Some(Duration::from_secs(30)))?;
    let mut server = Server::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        flush(&mut server, &mut sock)?;
        if server.is_closed() {
            break;
        }
        let n = match sock.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        server.receive(&buf[..n]);
        while let Some(event) = server.poll_event() {
            match event {
                ServerEvent::Call(_) => {}
                ServerEvent::Message { stream, message } => {
                    let _ = server.send_message(stream, &message);
                }
                ServerEvent::HalfClose { stream } => {
                    let _ = server.finish(stream, &Status::ok());
                }
                ServerEvent::Aborted { .. } => {}
            }
        }
    }
    // Send what is left (e.g. GOAWAY), then close.
    let _ = sock.shutdown(Shutdown::Write);
    // Drain briefly so the peer reads the GOAWAY before an RST.
    let _ = sock.set_read_timeout(Some(Duration::from_millis(200)));
    while matches!(sock.read(&mut buf), Ok(n) if n > 0) {}
    Ok(())
}
