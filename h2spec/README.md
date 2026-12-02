# h2spec harness

A small TCP server that runs [h2spec](https://github.com/summerwind/h2spec)
against `grpc_sans_io::Server`: one thread per connection, every gRPC call
answered with an echo of its messages and `OK`. h2spec sends plain HTTP
requests (`GET /`, `POST` without `application/grpc`); the server answers
those with `405` or `415` and a short `text/plain` body, which h2spec accepts
as a response.

Run it with `just h2spec` (or `scripts/h2spec.sh`), which downloads h2spec
v2.6.0 into `target/h2spec/`, starts the harness on 127.0.0.1:8080
(`H2SPEC_PORT`) and runs the `generic`, `http2` and `hpack` sections with
`--strict`.

Result: 147 of 147 tests pass, none excluded.

Excluding a test: h2spec has no option for it, so `scripts/h2spec.sh`
reads the JUnit report and ignores failures whose id is listed in
`excluded` there. Each entry needs a reason here.
