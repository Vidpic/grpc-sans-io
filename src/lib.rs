//! A `no_std` gRPC implementation over HTTP/2, sans-IO.
//!
//! Nothing here does I/O: a connection turns received bytes into events and
//! calls into bytes to send, so it runs on any transport (a TCP socket of
//! smoltcp, embassy-net, lwIP or std) and any executor, or none. Only
//! `alloc` is needed.
//!
//! - [`Server`]: unary and streaming calls (client, server and bidirectional
//!   streaming), metadata, `grpc-timeout`, trailers.
//! - [`UnaryServer`]: unary-only server with a request/reply interface.
//! - [`Client`]: unary and streaming calls to a gRPC server.
//!
//! HTTP/2 is implemented as far as gRPC needs it, with flow control in both
//! directions: received data is credited back as the application takes the
//! messages, and outgoing data never exceeds the peer's windows. Message
//! compression (gzip, deflate) needs the `compression` feature.
//!
//! The crate has no protobuf dependency: messages are bytes. Use `prost`
//! or any other encoder, and `grpc-sans-io-build` to generate service
//! traits and dispatchers from `.proto` files.
//!
//! # Server
//!
//! ```
//! use grpc_sans_io::{Server, ServerEvent, Status};
//!
//! let mut server = Server::new();
//! # let received: &[u8] = &[];
//! server.receive(received);
//! while let Some(event) = server.poll_event() {
//!     match event {
//!         ServerEvent::Call(call) => { /* look at call.path, call.metadata */ }
//!         ServerEvent::Message { stream, message } => {
//!             server.send_message(stream, &message).unwrap(); // echo
//!         }
//!         ServerEvent::HalfClose { stream } => {
//!             server.finish(stream, &Status::ok()).unwrap();
//!         }
//!         ServerEvent::Aborted { .. } => {}
//!     }
//! }
//! let to_send = server.pending_output().to_vec();
//! server.advance_output(to_send.len());
//! ```

#![no_std]
#![warn(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

extern crate alloc;
#[cfg(test)]
extern crate std;

mod client;
mod codec;
mod frame;
mod h2;
pub mod hpack;
mod huffman_table;
mod metadata;
mod server;
mod status;
mod unary_server;

pub use client::{Client, ClientConfig, ClientEvent, StartError};
pub use codec::Compression;
pub use metadata::{Metadata, MetadataError, MetadataValue};
pub use server::{Call, Server, ServerConfig, ServerEvent};
pub use status::{Code, Status};
pub use unary_server::{MAX_MESSAGE_SIZE, Request, UnaryServer};

/// HTTP/2 stream id of a call.
pub type StreamId = u32;

/// Error sending on a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendError {
    /// No such call, or it already finished.
    UnknownStream,
    /// The sending side of the call is closed.
    Closed,
    /// The response headers were already sent.
    HeadersSent,
}

#[cfg(test)]
mod tests;
