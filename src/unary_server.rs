//! Unary-only server: complete calls in, one reply out. A thin layer over
//! [`Server`] for services without streaming methods.

use crate::StreamId;
use crate::metadata::Metadata;
use crate::server::{Server, ServerConfig, ServerEvent};
use crate::status::Status;
use alloc::collections::{BTreeMap, VecDeque};
use alloc::string::String;
use alloc::vec::Vec;
use core::time::Duration;

/// Largest accepted request message of [`UnaryServer::new`], the same
/// default as tonic.
pub const MAX_MESSAGE_SIZE: usize = 4 * 1024 * 1024;

/// A complete unary gRPC call.
#[derive(Debug)]
pub struct Request {
    /// HTTP/2 stream the reply goes to.
    pub stream_id: StreamId,
    /// `:path`, e.g. `/package.Service/Method`.
    pub path: String,
    /// The request message (decompressed, without the length prefix).
    pub message: Vec<u8>,
    /// Custom metadata of the request.
    pub metadata: Metadata,
    /// `grpc-timeout` of the request.
    pub timeout: Option<Duration>,
}

struct Pending {
    path: String,
    metadata: Metadata,
    timeout: Option<Duration>,
    message: Option<Vec<u8>>,
}

/// Server side of one HTTP/2 connection carrying unary calls.
///
/// Sans-IO: feed received bytes into [`UnaryServer::receive`], take finished
/// calls from [`UnaryServer::poll_request`], answer them with
/// [`UnaryServer::respond`], and send what [`UnaryServer::pending_output`]
/// returns. For streaming calls use [`Server`].
pub struct UnaryServer {
    server: Server,
    pending: BTreeMap<StreamId, Pending>,
    ready: VecDeque<Request>,
}

impl Default for UnaryServer {
    fn default() -> Self {
        Self::new()
    }
}

impl UnaryServer {
    /// Starts a connection; the server's SETTINGS are queued right away.
    pub fn new() -> Self {
        Self::with_config(ServerConfig::default())
    }

    /// Starts a connection with `config`; the server's SETTINGS are queued
    /// right away.
    pub fn with_config(config: ServerConfig) -> Self {
        Self {
            server: Server::with_config(config),
            pending: BTreeMap::new(),
            ready: VecDeque::new(),
        }
    }

    /// True once the connection is finished (GOAWAY sent or received and
    /// all calls answered). Send the remaining output, then close the
    /// socket.
    pub fn is_closed(&self) -> bool {
        self.server.is_closed()
    }

    /// Bytes waiting to be sent.
    pub fn pending_output(&self) -> &[u8] {
        self.server.pending_output()
    }

    /// Marks the first `n` bytes of [`Self::pending_output`] as sent.
    pub fn advance_output(&mut self, n: usize) {
        self.server.advance_output(n)
    }

    /// Takes the next complete call.
    pub fn poll_request(&mut self) -> Option<Request> {
        self.ready.pop_front()
    }

    /// Processes received bytes.
    pub fn receive(&mut self, data: &[u8]) {
        self.server.receive(data);
        self.drain();
    }

    fn drain(&mut self) {
        while let Some(event) = self.server.poll_event() {
            match event {
                ServerEvent::Call(call) => {
                    self.pending.insert(
                        call.stream,
                        Pending {
                            path: call.path,
                            metadata: call.metadata,
                            timeout: call.timeout,
                            message: None,
                        },
                    );
                }
                ServerEvent::Message { stream, message } => {
                    let Some(p) = self.pending.get_mut(&stream) else {
                        continue;
                    };
                    // tonic takes the first message and drains the rest.
                    if p.message.is_none() {
                        p.message = Some(message);
                    }
                }
                ServerEvent::HalfClose { stream } => {
                    let Some(p) = self.pending.remove(&stream) else {
                        continue;
                    };
                    match p.message {
                        Some(message) => self.ready.push_back(Request {
                            stream_id: stream,
                            path: p.path,
                            message,
                            metadata: p.metadata,
                            timeout: p.timeout,
                        }),
                        None => {
                            let _ = self
                                .server
                                .finish(stream, &Status::internal("Missing request message."));
                        }
                    }
                }
                ServerEvent::Aborted { stream, .. } => {
                    self.pending.remove(&stream);
                    self.ready.retain(|r| r.stream_id != stream);
                }
            }
        }
    }

    /// Answers the call on `stream_id` with a response message or an error
    /// status. Calls the client cancelled meanwhile are ignored.
    pub fn respond(&mut self, stream_id: StreamId, result: Result<&[u8], Status>) {
        let _ = self.server.respond(stream_id, result);
    }

    /// Advances the clock and ends calls whose deadline passed with
    /// `CANCELLED` "Timeout expired", as tonic; see
    /// [`Server::handle_timeout`]. Calls already taken with
    /// [`Self::poll_request`] are covered until they are answered.
    pub fn handle_timeout(&mut self, now: Duration) {
        self.server.handle_timeout(now);
        self.drain();
    }

    /// True while the call on `stream` still waits for its answer: not
    /// cancelled by the client and not timed out.
    pub fn is_active(&self, stream: StreamId) -> bool {
        self.server.is_active(stream)
    }

    /// The earliest deadline of a running call.
    pub fn next_timeout(&self) -> Option<Duration> {
        self.server.next_timeout()
    }

    /// Sends GOAWAY (`NO_ERROR`) and stops taking new calls.
    pub fn shutdown(&mut self) {
        self.server.shutdown();
    }
}
