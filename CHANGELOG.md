# Changelog

All notable changes to `grpc-sans-io` and `grpc-sans-io-build` are listed
here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and both crates follow [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.1.0] - 2026-12-02

First release of both crates.

### grpc-sans-io

- `Server`: unary, client streaming, server streaming and bidirectional
  calls; metadata in headers and trailers; `grpc-timeout` with an optional
  server-wide limit; trailers-only error responses; HTTP 405/415 for
  requests that are not gRPC.
- `UnaryServer`: a unary-only server with a request/reply interface.
- `Client`: the same call types, deadlines, cancellation, and mapping of
  HTTP errors, stream resets and GOAWAY to gRPC status codes.
- HTTP/2 per RFC 9113: flow control in both directions, CONTINUATION,
  padding, PING, SETTINGS, graceful GOAWAY, stream state checks and header
  validation. Passes all 147 h2spec tests.
- HPACK: full decoder; the encoder sends literals only.
- `compression` feature: gzip and deflate via `miniz_oxide`.
- `no_std` with `alloc`; no unsafe code; MSRV 1.85.

### grpc-sans-io-build

- Generates server and client modules per service from `.proto` files on
  top of `prost-build`: method enum and paths, a service trait with an
  `async fn` per unary method, a dispatcher, and encode/decode helpers for
  every method. The generated code is `no_std`.

[Unreleased]: https://github.com/Vidpic/grpc-sans-io/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/Vidpic/grpc-sans-io/releases/tag/v0.1.0
