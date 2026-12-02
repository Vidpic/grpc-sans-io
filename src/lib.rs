//! A `no_std` gRPC implementation over HTTP/2, sans-IO.
//!
//! Nothing here does I/O: a connection turns received bytes into events and
//! calls into bytes to send, so it runs on any transport (a TCP socket of
//! smoltcp, embassy-net, lwIP or std) and any executor, or none. Only
//! `alloc` is needed.

#![no_std]
#![warn(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

extern crate alloc;
#[cfg(test)]
extern crate std;

mod codec;
mod frame;
mod h2;
pub mod hpack;
mod huffman_table;
mod metadata;
mod server;
mod status;
mod unary_server;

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
