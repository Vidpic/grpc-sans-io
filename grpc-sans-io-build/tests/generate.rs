//! Runs the generator on `tests/proto/echo.proto` and checks the output.
//! (prost-build formats the file with `prettyplease`, which also proves
//! that it parses.) That the code compiles and works is checked by the
//! interop test of the repository, which uses it.

use std::path::PathBuf;

fn generate(name: &str, builder: grpc_sans_io_build::Builder) -> String {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
    std::fs::create_dir_all(&dir).unwrap();
    let root = env!("CARGO_MANIFEST_DIR");
    builder
        .out_dir(&dir)
        .compile_protos(
            &[format!("{root}/tests/proto/echo.proto")],
            &[format!("{root}/tests/proto")],
        )
        .unwrap();
    std::fs::read_to_string(dir.join("demo.v1.rs")).unwrap()
}

/// `code` contains `item`, ignoring whitespace (the output is formatted).
fn has(code: &str, item: &str) -> bool {
    let squash = |s: &str| s.split_whitespace().collect::<String>().replace(",)", ")");
    squash(code).contains(&squash(item))
}

#[test]
fn server_and_client() {
    let code = generate("all", grpc_sans_io_build::configure());
    for item in [
        "pub struct EchoRequest",
        "pub mod echo_service_server {",
        "pub const SERVICE_NAME: &str = \"demo.v1.EchoService\";",
        "pub const ECHO_PATH: &str = \"/demo.v1.EchoService/Echo\";",
        "pub enum Method { Echo, Ping, Watch, Upload, Chat, }",
        "pub fn from_path(path: &str) -> Option<Method>",
        "Method::Upload => true",
        "pub const fn is_server_streaming(self) -> bool",
        "pub trait EchoService {",
        "/// Says it back.",
        "async fn echo(&mut self, request: super::EchoRequest, metadata: &::grpc_sans_io::Metadata) \
         -> Result<super::EchoResponse, ::grpc_sans_io::Status>;",
        // google.protobuf.Empty is `()`, as in prost.
        "async fn ping(&mut self, request: (), metadata: &::grpc_sans_io::Metadata) \
         -> Result<(), ::grpc_sans_io::Status>;",
        "pub async fn dispatch<S: EchoService>(svc: &mut S, path: &str, \
         metadata: &::grpc_sans_io::Metadata, message: &[u8]) \
         -> Option<Result<::prost::alloc::vec::Vec<u8>, ::grpc_sans_io::Status>>",
        "::grpc_sans_io::Code::Internal",
        "pub fn decode_upload_request(message: &[u8]) -> Result<super::EchoRequest, ::grpc_sans_io::Status>",
        "pub fn encode_chat_response(response: &super::EchoResponse) -> ::prost::alloc::vec::Vec<u8>",
        "pub mod echo_service_client {",
        "pub fn echo(client: &mut ::grpc_sans_io::Client, request: &super::EchoRequest, \
         metadata: &::grpc_sans_io::Metadata, timeout: Option<::core::time::Duration>) \
         -> Result<::grpc_sans_io::StreamId, ::grpc_sans_io::StartError>",
        "pub fn watch(client: &mut ::grpc_sans_io::Client,",
        "pub fn start_upload(client: &mut ::grpc_sans_io::Client,",
        "pub fn start_chat(",
        "pub fn send_chat_request(",
        "pub fn decode_watch_response(message: &[u8]) -> Result<super::EchoResponse, ::grpc_sans_io::Status>",
        "pub mod empty_server {",
        "pub trait Empty {}",
        "pub mod empty_client {",
    ] {
        assert!(has(&code, item), "missing `{item}` in\n{code}");
    }
    // Streaming methods are not in the trait and not dispatched.
    for item in [
        "async fn watch",
        "async fn upload",
        "async fn chat",
        "Method::Watch => Some",
    ] {
        assert!(!has(&code, item), "unexpected `{item}` in\n{code}");
    }
    // Nothing that needs std.
    assert!(!code.contains("std::"), "{code}");
}

#[test]
fn options() {
    let code = generate(
        "client_only",
        grpc_sans_io_build::configure()
            .build_server(false)
            .grpc_sans_io_path("crate::grpc"),
    );
    assert!(!code.contains("echo_service_server"));
    assert!(has(&code, "pub mod echo_service_client {"));
    assert!(has(&code, "client: &mut crate::grpc::Client"));
    assert!(!code.contains("::grpc_sans_io"));
}
