//! Code generator for [`grpc-sans-io`](https://crates.io/crates/grpc-sans-io):
//! typed service traits, dispatchers and client helpers from `.proto`
//! files, on top of [`prost-build`](prost_build).
//!
//! Use it from `build.rs`:
//!
//! ```no_run
//! fn main() -> std::io::Result<()> {
//!     grpc_sans_io_build::compile_protos(&["proto/echo.proto"], &["proto"])
//! }
//! ```
//!
//! and include the result with
//! `include!(concat!(env!("OUT_DIR"), "/<package>.rs"))`. Next to the
//! prost messages, each service `Foo` gets two modules:
//!
//! - `foo_server`: a `Method` enum (`from_path`, `path`, `name`,
//!   `is_client_streaming`, `is_server_streaming`), `<METHOD>_PATH`
//!   constants, a trait `Foo` with an `async fn` per unary method, a
//!   `dispatch` function that decodes a unary request, calls the trait and
//!   encodes the reply, and `decode_<method>_request` /
//!   `encode_<method>_response` for every method (streaming methods are
//!   driven with `grpc_sans_io::Server` events and these helpers).
//! - `foo_client`: for unary and server-streaming methods
//!   `<method>(client, &request, &metadata, timeout)` (start, send,
//!   half-close), for client- and bidi-streaming methods
//!   `start_<method>` and `send_<method>_request`, and
//!   `decode_<method>_response` for every method.
//!
//! The generated code is `no_std` (it uses `::prost::alloc` and `::core`)
//! and depends only on `prost` and `grpc_sans_io`.

#![warn(missing_docs)]

use heck::{ToSnakeCase, ToUpperCamelCase};
use prost_build::{Config, Method, Service, ServiceGenerator};
use std::fmt::Write as _;
use std::io;
use std::path::{Path, PathBuf};

pub use prost_build;

/// Compiles `protos` (searching `includes` for imports) into `OUT_DIR`
/// with the default [`Builder`].
///
/// # Errors
///
/// Fails if `OUT_DIR` is not set (outside a build script), if `protoc`
/// cannot be run or rejects the files, or if the output cannot be written.
pub fn compile_protos(
    protos: &[impl AsRef<Path>],
    includes: &[impl AsRef<Path>],
) -> io::Result<()> {
    configure().compile_protos(protos, includes)
}

/// A [`Builder`] with the defaults: server and client code, the crate at
/// `::grpc_sans_io`, output to `OUT_DIR`.
pub fn configure() -> Builder {
    Builder {
        build_server: true,
        build_client: true,
        crate_path: String::from("::grpc_sans_io"),
        out_dir: None,
        emit_rerun_if_changed: std::env::var_os("OUT_DIR").is_some(),
    }
}

/// Code generation settings.
#[derive(Debug, Clone)]
pub struct Builder {
    build_server: bool,
    build_client: bool,
    crate_path: String,
    out_dir: Option<PathBuf>,
    emit_rerun_if_changed: bool,
}

impl Builder {
    /// Generate the `<service>_server` modules (default true).
    pub fn build_server(mut self, enable: bool) -> Self {
        self.build_server = enable;
        self
    }

    /// Generate the `<service>_client` modules (default true).
    pub fn build_client(mut self, enable: bool) -> Self {
        self.build_client = enable;
        self
    }

    /// Path of the `grpc-sans-io` crate in the generated code (default
    /// `::grpc_sans_io`), e.g. when it is re-exported by another crate.
    pub fn grpc_sans_io_path(mut self, path: impl Into<String>) -> Self {
        self.crate_path = path.into();
        self
    }

    /// Output directory (default `OUT_DIR`).
    pub fn out_dir(mut self, dir: impl AsRef<Path>) -> Self {
        self.out_dir = Some(dir.as_ref().to_path_buf());
        self
    }

    /// Print `cargo:rerun-if-changed` for the protos (default: when run
    /// from a build script).
    pub fn emit_rerun_if_changed(mut self, enable: bool) -> Self {
        self.emit_rerun_if_changed = enable;
        self
    }

    /// The service generator, to plug into an own [`prost_build::Config`].
    pub fn service_generator(&self) -> Box<dyn ServiceGenerator> {
        Box::new(Generator {
            build_server: self.build_server,
            build_client: self.build_client,
            crate_path: self.crate_path.clone(),
        })
    }

    /// Compiles `protos` (searching `includes` for imports).
    ///
    /// # Errors
    ///
    /// Fails if no output directory is set and `OUT_DIR` is missing, if
    /// `protoc` cannot be run or rejects the files, or if the output cannot
    /// be written.
    pub fn compile_protos(
        self,
        protos: &[impl AsRef<Path>],
        includes: &[impl AsRef<Path>],
    ) -> io::Result<()> {
        self.compile_protos_with_config(Config::new(), protos, includes)
    }

    /// Compiles `protos` with a prepared prost [`Config`] (extern paths,
    /// attributes, ...). Its service generator and, if set here, its
    /// output directory are replaced.
    ///
    /// # Errors
    ///
    /// Fails if no output directory is set and `OUT_DIR` is missing, if
    /// `protoc` cannot be run or rejects the files, or if the output cannot
    /// be written.
    pub fn compile_protos_with_config(
        self,
        mut config: Config,
        protos: &[impl AsRef<Path>],
        includes: &[impl AsRef<Path>],
    ) -> io::Result<()> {
        if let Some(dir) = &self.out_dir {
            config.out_dir(dir);
        }
        if self.emit_rerun_if_changed {
            for p in protos {
                println!("cargo:rerun-if-changed={}", p.as_ref().display());
            }
        }
        config.service_generator(self.service_generator());
        config.compile_protos(protos, includes)
    }
}

/// The [`ServiceGenerator`] behind [`Builder`].
struct Generator {
    build_server: bool,
    build_client: bool,
    crate_path: String,
}

impl ServiceGenerator for Generator {
    fn generate(&mut self, service: Service, buf: &mut String) {
        if self.build_server {
            self.server(&service, buf);
        }
        if self.build_client {
            self.client(&service, buf);
        }
    }
}

/// A method type as seen from inside a generated module.
fn rust_type(t: &str) -> String {
    const NON_PATH: &[&str] = &["()", "bool", "i32", "i64", "u32", "u64", "f32", "f64"];
    if NON_PATH.contains(&t) || t.starts_with("::") || t.starts_with("crate::") {
        t.to_string()
    } else {
        format!("super::{t}")
    }
}

/// The method name without a raw-identifier prefix, to build other names.
fn base(m: &Method) -> &str {
    m.name.strip_prefix("r#").unwrap_or(&m.name)
}

fn const_name(m: &Method) -> String {
    format!("{}_PATH", base(m).to_uppercase())
}

fn variant(m: &Method) -> String {
    base(m).to_upper_camel_case()
}

fn full_name(s: &Service) -> String {
    if s.package.is_empty() {
        s.proto_name.clone()
    } else {
        format!("{}.{}", s.package, s.proto_name)
    }
}

fn doc(m: &Method, indent: u8, buf: &mut String) {
    let mut s = String::new();
    m.comments.append_with_indent(indent, &mut s);
    buf.push_str(&s);
}

/// `SERVICE_NAME` and the path constants.
fn constants(s: &Service, buf: &mut String) {
    let name = full_name(s);
    let _ = writeln!(buf, "    /// Full name of the service.");
    let _ = writeln!(buf, "    pub const SERVICE_NAME: &str = \"{name}\";");
    for m in &s.methods {
        let _ = writeln!(buf, "    /// `:path` of `{}`.", m.proto_name);
        let _ = writeln!(
            buf,
            "    pub const {}: &str = \"/{name}/{}\";",
            const_name(m),
            m.proto_name
        );
    }
}

impl Generator {
    fn server(&self, s: &Service, buf: &mut String) {
        let g = &self.crate_path;
        let module = format!("{}_server", s.name.to_snake_case());
        let name = full_name(s);
        let _ = writeln!(buf, "/// Server side of `{name}` for grpc-sans-io.");
        let _ = writeln!(buf, "pub mod {module} {{");
        let _ = writeln!(
            buf,
            "    #![allow(unused_variables, dead_code, missing_docs, unreachable_patterns, \
             clippy::let_unit_value, clippy::unit_arg, clippy::match_single_binding)]"
        );
        constants(s, buf);

        // Method enum.
        let _ = writeln!(buf, "    /// The methods of `{name}`.");
        let _ = writeln!(
            buf,
            "    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]"
        );
        let _ = writeln!(buf, "    pub enum Method {{");
        for m in &s.methods {
            let _ = writeln!(buf, "        {},", variant(m));
        }
        let _ = writeln!(buf, "    }}");
        let _ = writeln!(buf, "    impl Method {{");
        let all: Vec<String> = s
            .methods
            .iter()
            .map(|m| format!("Method::{}", variant(m)))
            .collect();
        let _ = writeln!(buf, "        /// All methods.");
        let _ = writeln!(
            buf,
            "        pub const ALL: &'static [Method] = &[{}];",
            all.join(", ")
        );
        let _ = writeln!(
            buf,
            "        /// The method of a `:path`, if it belongs to this service."
        );
        let _ = writeln!(
            buf,
            "        pub fn from_path(path: &str) -> Option<Method> {{"
        );
        let _ = writeln!(buf, "            match path {{");
        for m in &s.methods {
            let _ = writeln!(
                buf,
                "                {} => Some(Method::{}),",
                const_name(m),
                variant(m)
            );
        }
        let _ = writeln!(buf, "                _ => None,");
        let _ = writeln!(buf, "            }}");
        let _ = writeln!(buf, "        }}");
        let table =
            |buf: &mut String, f: &str, ty: &str, doc: &str, val: &dyn Fn(&Method) -> String| {
                let _ = writeln!(buf, "        /// {doc}");
                let _ = writeln!(buf, "        pub const fn {f}(self) -> {ty} {{");
                let _ = writeln!(buf, "            match self {{");
                for m in &s.methods {
                    let _ = writeln!(buf, "                Method::{} => {},", variant(m), val(m));
                }
                let _ = writeln!(buf, "            }}");
                let _ = writeln!(buf, "        }}");
            };
        table(
            buf,
            "path",
            "&'static str",
            "The `:path` of the method.",
            &|m| const_name(m),
        );
        table(
            buf,
            "name",
            "&'static str",
            "The method name in the `.proto` file.",
            &|m| format!("\"{}\"", m.proto_name),
        );
        table(
            buf,
            "is_client_streaming",
            "bool",
            "True if the client sends a stream of messages.",
            &|m| m.client_streaming.to_string(),
        );
        table(
            buf,
            "is_server_streaming",
            "bool",
            "True if the server sends a stream of messages.",
            &|m| m.server_streaming.to_string(),
        );
        let _ = writeln!(buf, "    }}");

        // Typed message helpers.
        for m in &s.methods {
            let b = base(m);
            let req = rust_type(&m.input_type);
            let resp = rust_type(&m.output_type);
            let _ = writeln!(
                buf,
                "    /// Decodes a request message of `{}`; a malformed one is `INTERNAL` with \
                 prost's error text, as in tonic.",
                m.proto_name
            );
            let _ = writeln!(
                buf,
                "    pub fn decode_{b}_request(message: &[u8]) -> Result<{req}, {g}::Status> {{"
            );
            let _ = writeln!(
                buf,
                "        <{req} as ::prost::Message>::decode(message).map_err(|e| {g}::Status::new(\
                 {g}::Code::Internal, ::prost::alloc::string::ToString::to_string(&e)))"
            );
            let _ = writeln!(buf, "    }}");
            let _ = writeln!(
                buf,
                "    /// Encodes a response message of `{}`.",
                m.proto_name
            );
            let _ = writeln!(
                buf,
                "    pub fn encode_{b}_response(response: &{resp}) -> ::prost::alloc::vec::Vec<u8> {{"
            );
            let _ = writeln!(buf, "        ::prost::Message::encode_to_vec(response)");
            let _ = writeln!(buf, "    }}");
        }

        // Trait of the unary methods.
        let unary: Vec<&Method> = s
            .methods
            .iter()
            .filter(|m| !m.client_streaming && !m.server_streaming)
            .collect();
        let _ = writeln!(
            buf,
            "    /// The unary methods of `{name}`. Streaming methods are driven with \
             `{g}::Server` events and the `decode_*_request` / `encode_*_response` helpers."
        );
        let _ = writeln!(buf, "    #[allow(async_fn_in_trait)]");
        let _ = writeln!(buf, "    pub trait {} {{", s.name);
        for m in &unary {
            doc(m, 2, buf);
            let _ = writeln!(
                buf,
                "        async fn {}(&mut self, request: {}, metadata: &{g}::Metadata) -> Result<{}, {g}::Status>;",
                m.name,
                rust_type(&m.input_type),
                rust_type(&m.output_type)
            );
        }
        let _ = writeln!(buf, "    }}");

        // Dispatcher.
        let _ = writeln!(
            buf,
            "    /// Runs a unary call: decodes `message`, calls the method of `svc` and \
             encodes its reply. `None` if `path` is not a unary method of this service; \
             tonic answers an unknown path with `Status::unimplemented(\"\")`."
        );
        let _ = writeln!(
            buf,
            "    pub async fn dispatch<S: {}>(svc: &mut S, path: &str, metadata: &{g}::Metadata, \
             message: &[u8]) -> Option<Result<::prost::alloc::vec::Vec<u8>, {g}::Status>> {{",
            s.name
        );
        let _ = writeln!(buf, "        match Method::from_path(path)? {{");
        for m in &unary {
            let b = base(m);
            let _ = writeln!(
                buf,
                "            Method::{} => Some(match decode_{b}_request(message) {{",
                variant(m)
            );
            let _ = writeln!(
                buf,
                "                Ok(request) => svc.{}(request, metadata).await.map(|r| encode_{b}_response(&r)),",
                m.name
            );
            let _ = writeln!(buf, "                Err(status) => Err(status),");
            let _ = writeln!(buf, "            }}),");
        }
        let _ = writeln!(buf, "            _ => None,");
        let _ = writeln!(buf, "        }}");
        let _ = writeln!(buf, "    }}");
        let _ = writeln!(buf, "}}");
    }

    fn client(&self, s: &Service, buf: &mut String) {
        let g = &self.crate_path;
        let module = format!("{}_client", s.name.to_snake_case());
        let name = full_name(s);
        let _ = writeln!(
            buf,
            "/// Client side of `{name}`: typed helpers for `{g}::Client`."
        );
        let _ = writeln!(buf, "pub mod {module} {{");
        let _ = writeln!(
            buf,
            "    #![allow(unused_variables, dead_code, missing_docs, clippy::let_unit_value, \
             clippy::unit_arg)]"
        );
        constants(s, buf);
        for m in &s.methods {
            let b = base(m);
            let path = const_name(m);
            let req = rust_type(&m.input_type);
            let resp = rust_type(&m.output_type);
            if m.client_streaming {
                doc(m, 1, buf);
                let _ = writeln!(
                    buf,
                    "    ///\n    /// Starts the call; send requests with `send_{b}_request`, then \
                     `Client::close_send`."
                );
                let _ = writeln!(
                    buf,
                    "    pub fn start_{b}(client: &mut {g}::Client, metadata: &{g}::Metadata, \
                     timeout: Option<::core::time::Duration>) -> Result<{g}::StreamId, {g}::StartError> {{"
                );
                let _ = writeln!(buf, "        client.start_call({path}, metadata, timeout)");
                let _ = writeln!(buf, "    }}");
                let _ = writeln!(
                    buf,
                    "    /// Sends a request message of `{}`.",
                    m.proto_name
                );
                let _ = writeln!(
                    buf,
                    "    pub fn send_{b}_request(client: &mut {g}::Client, stream: {g}::StreamId, \
                     request: &{req}) -> Result<(), {g}::SendError> {{"
                );
                let _ = writeln!(
                    buf,
                    "        client.send_message(stream, &::prost::Message::encode_to_vec(request))"
                );
                let _ = writeln!(buf, "    }}");
            } else {
                doc(m, 1, buf);
                let _ = writeln!(
                    buf,
                    "    ///\n    /// Starts the call: sends the request and half-closes. Decode \
                     the response messages with `decode_{b}_response`."
                );
                let _ = writeln!(
                    buf,
                    "    pub fn {}(client: &mut {g}::Client, request: &{req}, metadata: &{g}::Metadata, \
                     timeout: Option<::core::time::Duration>) -> Result<{g}::StreamId, {g}::StartError> {{",
                    m.name
                );
                let _ = writeln!(
                    buf,
                    "        client.unary({path}, metadata, timeout, &::prost::Message::encode_to_vec(request))"
                );
                let _ = writeln!(buf, "    }}");
            }
            let _ = writeln!(
                buf,
                "    /// Encodes a request message of `{}`.",
                m.proto_name
            );
            let _ = writeln!(
                buf,
                "    pub fn encode_{b}_request(request: &{req}) -> ::prost::alloc::vec::Vec<u8> {{"
            );
            let _ = writeln!(buf, "        ::prost::Message::encode_to_vec(request)");
            let _ = writeln!(buf, "    }}");
            let _ = writeln!(
                buf,
                "    /// Decodes a response message of `{}`; a malformed one is `INTERNAL`.",
                m.proto_name
            );
            let _ = writeln!(
                buf,
                "    pub fn decode_{b}_response(message: &[u8]) -> Result<{resp}, {g}::Status> {{"
            );
            let _ = writeln!(
                buf,
                "        <{resp} as ::prost::Message>::decode(message).map_err(|e| {g}::Status::new(\
                 {g}::Code::Internal, ::prost::alloc::string::ToString::to_string(&e)))"
            );
            let _ = writeln!(buf, "    }}");
        }
        let _ = writeln!(buf, "}}");
    }
}
