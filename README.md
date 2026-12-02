<h1 align="center">grpc-sans-io</h1>

<p align="center">
  <code>no_std</code> gRPC over HTTP/2, sans-IO:<br>
  server and client, unary and streaming calls
</p>

<p align="center">
  <a href="https://crates.io/crates/grpc-sans-io"><img alt="crates.io" src="https://img.shields.io/crates/v/grpc-sans-io?style=flat-square&logo=rust&logoColor=white&color=e43716"></a>
  <a href="https://docs.rs/grpc-sans-io"><img alt="docs.rs" src="https://img.shields.io/docsrs/grpc-sans-io?style=flat-square&logo=docsdotrs&logoColor=white"></a>
  <a href="https://github.com/Vidpic/grpc-sans-io/actions/workflows/ci.yml"><img alt="CI" src="https://img.shields.io/github/actions/workflow/status/Vidpic/grpc-sans-io/ci.yml?branch=main&style=flat-square&logo=github&label=CI"></a>
  <a href="#license"><img alt="License: MIT OR Apache-2.0" src="https://img.shields.io/badge/license-MIT%20%7C%20Apache--2.0-8b5cf6?style=flat-square"></a>
  <br>
  <a href="Cargo.toml"><img alt="MSRV 1.85" src="https://img.shields.io/badge/MSRV-1.85-dea584?style=flat-square&logo=rust&logoColor=white"></a>
  <a href="src/lib.rs"><img alt="no_std" src="https://img.shields.io/badge/no__std-yes-22c55e?style=flat-square"></a>
  <a href="h2spec/README.md"><img alt="h2spec 147/147" src="https://img.shields.io/badge/h2spec-147%2F147-22c55e?style=flat-square"></a>
  <a href="https://crates.io/crates/grpc-sans-io-build"><img alt="grpc-sans-io-build on crates.io" src="https://img.shields.io/crates/v/grpc-sans-io-build?style=flat-square&logo=rust&logoColor=white&label=grpc-sans-io-build&color=e43716"></a>
</p>

<p align="center">
  <a href="#example">Example</a> ·
  <a href="#tests">Tests</a> ·
  <a href="grpc-sans-io-build/src/lib.rs">Code generator</a>
</p>

gRPC over HTTP/2 for `no_std` targets, sans-IO. A connection turns received
bytes into events and calls into bytes to send, so it runs on any transport
(smoltcp, embassy-net, lwIP, std sockets) and any executor, or none. Only
`alloc` is needed.

- Server: unary, client streaming, server streaming and bidirectional
  calls; metadata (ASCII and `-bin`) in headers and trailers; `grpc-timeout`;
  trailers-only error responses; plain HTTP 405/415 for requests that are
  not gRPC.
- Client: the same call types, `grpc-timeout`, cancellation, mapping of
  HTTP errors and GOAWAY to gRPC status codes.
- `UnaryServer`: a unary-only server with a request/reply interface.
- HTTP/2: flow control in both directions (received data is credited
  as the application takes messages, outgoing data never exceeds the
  peer's windows), CONTINUATION, padding, PING, SETTINGS, graceful GOAWAY,
  stream state checks and header validation per RFC 9113, full HPACK
  decoder.
- Compression (feature `compression`): gzip and deflate, via
  `miniz_oxide`.

Not supported: TLS (wrap the transport), server push (gRPC does not use
it), HPACK dynamic-table compression of sent headers (only literals are
sent, which every HPACK decoder must accept).

Deadlines need a clock: call `handle_timeout(now)`.

The crate has no protobuf dependency; messages are bytes. Use `prost` or any
other encoder. `grpc-sans-io-build` (in `grpc-sans-io-build/`) generates service
traits, dispatchers and client helpers from `.proto` files.

## Example

```rust,ignore
use grpc_sans_io::{Server, ServerEvent, Status};

let mut server = Server::new();
loop {
    // Send what the server produced, then read from the transport.
    let out = server.pending_output();
    transport.write_all(out)?;
    let n = out.len();
    server.advance_output(n);
    if server.is_closed() {
        break;
    }
    let n = transport.read(&mut buf)?;
    server.receive(&buf[..n]);

    while let Some(event) = server.poll_event() {
        match event {
            ServerEvent::Call(call) => { /* call.path, call.metadata, call.timeout */ }
            ServerEvent::Message { stream, message } => {
                server.send_message(stream, &message)?; // echo
            }
            ServerEvent::HalfClose { stream } => {
                server.finish(stream, &Status::ok())?;
            }
            ServerEvent::Aborted { .. } => {}
        }
    }
}
```

## Tests

[`just`](https://github.com/casey/just) runs the tasks (`just --list`):

```bash
just ci         # fmt, clippy, tests, no_std builds, docs, feature powerset
just test       # unit and in-memory client/server tests
just msrv       # build and test on Rust 1.85
just interop    # against tonic over TCP, both directions (needs protoc)
just h2spec     # HTTP/2 conformance suite
just fuzz       # cargo-fuzz targets for HPACK, server and client
just fuzz 300   # the same, 300 s per target
```

`interop/` is a separate crate so tonic/tokio stay out of the library's
dependency tree.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally
submitted for inclusion in this crate by you, as defined in the Apache-2.0
license, shall be dual licensed as above, without any additional terms or
conditions.
