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
mod status;

pub use codec::Compression;
pub use metadata::{Metadata, MetadataError, MetadataValue};
pub use status::{Code, Status};
