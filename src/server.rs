//! gRPC server: unary and streaming calls on one HTTP/2 connection.

use crate::codec::{self, Compression, Direction, MessageReader};
use crate::frame::error;
use crate::h2::{Core, Event, Limits, Role};
use crate::hpack;
use crate::metadata::{self, Metadata};
use crate::status::{self, Status};
use crate::{SendError, StreamId};
use alloc::collections::{BTreeMap, VecDeque};
use alloc::string::String;
use alloc::vec::Vec;
use core::time::Duration;

/// Server settings. The defaults are those of a tonic server (tonic 0.14
/// on hyper 1).
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// Largest request message accepted; larger ones end the call with
    /// `OUT_OF_RANGE`. Default 4 MiB, as tonic.
    pub max_message_size: usize,
    /// `SETTINGS_MAX_CONCURRENT_STREAMS`: calls a client may run at once.
    /// Default 200, as hyper.
    pub max_concurrent_streams: u32,
    /// Receive window per stream (at least 65535; default 1 MiB, as hyper).
    /// Also bounds how much of a stream's received messages wait in
    /// [`Server::poll_event`] before the client is held back.
    pub initial_window: u32,
    /// Receive window of the whole connection (at least 65535; default
    /// 1 MiB, as hyper).
    pub connection_window: u32,
    /// `SETTINGS_MAX_HEADER_LIST_SIZE` (default 16 KiB, as hyper).
    pub max_header_list_size: u32,
    /// Encodings accepted for requests (tonic's `accept_compressed`). Empty
    /// by default: compressed requests get `UNIMPLEMENTED`.
    pub accept_compressed: Vec<Compression>,
    /// Encodings for responses (tonic's `send_compressed`), used when the
    /// client accepts one of them. Empty by default.
    pub send_compressed: Vec<Compression>,
    /// Upper limit for every call's deadline (tonic's `Server::timeout`);
    /// the shorter of this and the client's `grpc-timeout` applies. Needs
    /// [`Server::handle_timeout`].
    pub timeout: Option<Duration>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            max_message_size: 4 * 1024 * 1024,
            max_concurrent_streams: 200,
            initial_window: 1024 * 1024,
            connection_window: 1024 * 1024,
            max_header_list_size: 16 * 1024,
            accept_compressed: Vec::new(),
            send_compressed: Vec::new(),
            timeout: None,
        }
    }
}

impl ServerConfig {
    pub(crate) fn limits(&self) -> Limits {
        Limits {
            initial_window: self.initial_window.max(65_535),
            connection_window: self.connection_window.max(65_535),
            max_concurrent_streams: self.max_concurrent_streams,
            max_header_list_size: self.max_header_list_size,
        }
    }
}

/// A new call: its request headers.
#[derive(Debug, Clone)]
pub struct Call {
    /// The call's stream, to answer it with.
    pub stream: StreamId,
    /// `:path`, e.g. `/package.Service/Method`.
    pub path: String,
    /// `:authority`, if the client sent one.
    pub authority: Option<String>,
    /// Custom metadata (reserved headers removed, `-bin` values decoded).
    pub metadata: Metadata,
    /// `grpc-timeout`: the client gives up after this long. With
    /// [`Server::handle_timeout`] the server ends the call itself, as tonic
    /// does.
    pub timeout: Option<Duration>,
}

impl Call {
    /// The service part of the path (`package.Service`).
    pub fn service(&self) -> &str {
        self.path
            .strip_prefix('/')
            .and_then(|p| p.split_once('/'))
            .map_or("", |(s, _)| s)
    }

    /// The method part of the path (`Method`).
    pub fn method(&self) -> &str {
        self.path.rsplit_once('/').map_or("", |(_, m)| m)
    }
}

/// What happened on the connection.
#[derive(Debug)]
pub enum ServerEvent {
    /// A client started a call. Messages and the half-close follow.
    Call(Call),
    /// A request message arrived.
    Message {
        /// The call.
        stream: StreamId,
        /// The message, decompressed and without the length prefix.
        message: Vec<u8>,
    },
    /// The client sent its last message. The call stays open until
    /// [`Server::finish`].
    HalfClose {
        /// The call.
        stream: StreamId,
    },
    /// The call ended without [`Server::finish`]: the client cancelled it
    /// (`CANCELLED`), the connection failed, its request was invalid, or its
    /// deadline passed (`CANCELLED` "Timeout expired"). In the last two
    /// cases `status` was already sent to the client.
    Aborted {
        /// The call.
        stream: StreamId,
        /// Why the call ended.
        status: Status,
    },
}

struct ServerCall {
    reader: MessageReader,
    compression: Compression,
    headers_sent: bool,
    /// Bytes of received messages still waiting in the event queue.
    held: usize,
    /// Received bytes not yet credited back to the client.
    owed: usize,
    /// When the call times out, unless the response headers went out
    /// before (tonic's deadline covers the handler, not the response body).
    deadline: Option<Duration>,
}

/// The server side of one HTTP/2 connection.
///
/// Sans-IO: feed received bytes into [`Self::receive`], handle
/// [`Self::poll_event`], answer with [`Self::send_message`] and
/// [`Self::finish`], and send what [`Self::pending_output`] returns.
pub struct Server {
    core: Core,
    config: ServerConfig,
    calls: BTreeMap<StreamId, ServerCall>,
    events: VecDeque<ServerEvent>,
    /// The application's clock, as last given to `handle_timeout`.
    now: Duration,
}

impl Default for Server {
    fn default() -> Self {
        Self::new()
    }
}

impl Server {
    /// Starts a connection with the default [`ServerConfig`].
    pub fn new() -> Self {
        Self::with_config(ServerConfig::default())
    }

    /// Starts a connection; the server's SETTINGS are queued right away.
    pub fn with_config(config: ServerConfig) -> Self {
        Self {
            core: Core::new(Role::Server, config.limits()),
            config,
            calls: BTreeMap::new(),
            events: VecDeque::new(),
            now: Duration::ZERO,
        }
    }

    /// Advances the server's clock to `now` (any monotonic time, e.g. since
    /// boot) and ends every call whose deadline passed with `CANCELLED`
    /// "Timeout expired", as tonic does. Call it before
    /// [`Self::receive`], so new calls start their deadline at the right
    /// time, and again at [`Self::next_timeout`]. Without it, deadlines are
    /// only reported in [`Call::timeout`].
    pub fn handle_timeout(&mut self, now: Duration) {
        self.now = self.now.max(now);
        let expired: Vec<StreamId> = self
            .calls
            .iter()
            .filter(|(_, c)| c.deadline.is_some_and(|d| d <= self.now))
            .map(|(&id, _)| id)
            .collect();
        for stream in expired {
            self.abort(stream, Status::timeout_expired());
        }
    }

    /// True while the call on `stream` runs: not finished, cancelled or
    /// timed out.
    pub fn is_active(&self, stream: StreamId) -> bool {
        self.calls.contains_key(&stream)
    }

    /// The earliest deadline of a running call, for the timer that drives
    /// [`Self::handle_timeout`].
    pub fn next_timeout(&self) -> Option<Duration> {
        self.calls.values().filter_map(|c| c.deadline).min()
    }

    /// Bytes waiting to be sent.
    pub fn pending_output(&self) -> &[u8] {
        self.core.pending_output()
    }

    /// Marks the first `n` bytes of [`Self::pending_output`] as sent.
    pub fn advance_output(&mut self, n: usize) {
        self.core.advance_output(n)
    }

    /// True once the connection is finished. Send the remaining output,
    /// then close the transport.
    pub fn is_closed(&self) -> bool {
        self.core.is_closed()
    }

    /// Sends GOAWAY: no new calls; running calls finish normally.
    pub fn shutdown(&mut self) {
        self.core.shutdown();
    }

    /// Bytes queued on `stream` that the client's flow-control window did
    /// not let out yet. Use it to pace a streaming response.
    pub fn queued(&self, stream: StreamId) -> usize {
        self.core.queued(stream)
    }

    /// Processes received bytes.
    pub fn receive(&mut self, data: &[u8]) {
        self.core.receive(data);
        while let Some(event) = self.core.poll_event() {
            match event {
                Event::Headers {
                    stream,
                    fields,
                    end_stream,
                    trailers: false,
                } => self.on_request(stream, fields, end_stream),
                Event::Headers { stream, .. } => self.on_end(stream),
                Event::Data {
                    stream,
                    data,
                    end_stream,
                } => {
                    self.on_data(stream, &data);
                    if end_stream {
                        self.on_end(stream);
                    }
                }
                Event::Reset {
                    stream,
                    code,
                    initiator,
                } => {
                    if self.calls.remove(&stream).is_some() {
                        let status = crate::status::from_h2_reset(code, initiator);
                        self.events
                            .push_back(ServerEvent::Aborted { stream, status });
                    }
                }
            }
        }
    }

    /// The next event.
    pub fn poll_event(&mut self) -> Option<ServerEvent> {
        let event = self.events.pop_front()?;
        if let ServerEvent::Message { stream, message } = &event {
            let stream = *stream;
            let size = message.len() + 5;
            if let Some(call) = self.calls.get_mut(&stream) {
                call.held = call.held.saturating_sub(size);
            }
            self.settle(stream);
        }
        Some(event)
    }

    /// Sends the response headers with custom metadata. Optional: the
    /// first message or [`Self::finish`] sends them otherwise.
    ///
    /// # Errors
    ///
    /// [`SendError::UnknownStream`] if the call is not running,
    /// [`SendError::HeadersSent`] if the headers already went out.
    pub fn send_headers(&mut self, stream: StreamId, metadata: &Metadata) -> Result<(), SendError> {
        let call = self
            .calls
            .get_mut(&stream)
            .ok_or(SendError::UnknownStream)?;
        if call.headers_sent {
            return Err(SendError::HeadersSent);
        }
        call.headers_sent = true;
        call.deadline = None;
        let mut block = response_headers(call.compression, &self.config.accept_compressed);
        metadata.encode(&mut block);
        if !self.core.send_headers(stream, block, false) {
            return Err(SendError::UnknownStream);
        }
        Ok(())
    }

    /// Sends a response message. Unary calls send exactly one.
    ///
    /// # Errors
    ///
    /// [`SendError::UnknownStream`] if the call is not running.
    pub fn send_message(&mut self, stream: StreamId, message: &[u8]) -> Result<(), SendError> {
        let call = self.calls.get(&stream).ok_or(SendError::UnknownStream)?;
        if !call.headers_sent {
            self.send_headers(stream, &Metadata::new())?;
        }
        let compression = self.calls[&stream].compression;
        if !self
            .core
            .send_data(stream, codec::encode(message, compression), false)
        {
            return Err(SendError::UnknownStream);
        }
        Ok(())
    }

    /// Ends the call with `status`.
    ///
    /// # Errors
    ///
    /// [`SendError::UnknownStream`] if the call is not running.
    pub fn finish(&mut self, stream: StreamId, status: &Status) -> Result<(), SendError> {
        self.finish_with_trailers(stream, status, &Metadata::new())
    }

    /// Ends the call with `status` and custom trailing metadata.
    ///
    /// # Errors
    ///
    /// [`SendError::UnknownStream`] if the call is not running.
    pub fn finish_with_trailers(
        &mut self,
        stream: StreamId,
        status: &Status,
        trailers: &Metadata,
    ) -> Result<(), SendError> {
        let call = self.calls.remove(&stream).ok_or(SendError::UnknownStream)?;
        let mut block = Vec::new();
        if !call.headers_sent {
            // Trailers-only response: `:status` and `content-type` only, as
            // tonic's `Status::into_http`.
            hpack::encode_indexed(&mut block, hpack::STATUS_200);
            hpack::encode_literal_indexed_name(
                &mut block,
                hpack::CONTENT_TYPE,
                b"application/grpc",
            );
        }
        status_fields(&mut block, status);
        trailers.encode(&mut block);
        self.core.send_headers(stream, block, true);
        self.end_stream(stream, call.owed);
        Ok(())
    }

    /// Answers a unary call: the reply message and `OK`, or an error status.
    ///
    /// # Errors
    ///
    /// [`SendError::UnknownStream`] if the call is not running.
    pub fn respond(
        &mut self,
        stream: StreamId,
        result: Result<&[u8], Status>,
    ) -> Result<(), SendError> {
        match result {
            Ok(message) => {
                self.send_message(stream, message)?;
                self.finish(stream, &Status::ok())
            }
            Err(status) => self.finish(stream, &status),
        }
    }

    /// After the response ended: tell a client that is still sending to
    /// stop, and credit what it sent.
    fn end_stream(&mut self, stream: StreamId, owed: usize) {
        self.core.release(stream, owed);
        if !self.core.remote_ended(stream) {
            self.core.reset_after_queue(stream, error::NO_ERROR);
        }
    }

    fn on_request(&mut self, stream: StreamId, fields: Vec<(Vec<u8>, Vec<u8>)>, end_stream: bool) {
        let mut path = None;
        let mut authority = None;
        let mut method_post = false;
        let mut content_type_ok = false;
        let mut encoding: Option<Vec<u8>> = None;
        let mut accept: Vec<u8> = Vec::new();
        let mut timeout = None;
        let mut md = Metadata::new();
        for (name, value) in fields {
            match name.as_slice() {
                b":path" => path = Some(String::from_utf8_lossy(&value).into_owned()),
                b":authority" => authority = Some(String::from_utf8_lossy(&value).into_owned()),
                b":method" => method_post = value == b"POST",
                b"content-type" => {
                    content_type_ok = value == b"application/grpc"
                        || value.starts_with(b"application/grpc+")
                        || value.starts_with(b"application/grpc;")
                }
                b"grpc-encoding" => encoding = Some(value),
                b"grpc-accept-encoding" => accept = value,
                b"grpc-timeout" => timeout = metadata::parse_timeout(&value),
                _ => md.push_received(&name, &value),
            }
        }
        if !method_post {
            self.reject_http(stream, b"405", b"gRPC requires POST\n");
            return;
        }
        if !content_type_ok {
            self.reject_http(stream, b"415", b"content-type is not application/grpc\n");
            return;
        }
        let recv_compression =
            match codec::received_encoding(&self.config.accept_compressed, encoding.as_deref()) {
                Ok(c) => c,
                Err((status, accept)) => {
                    let mut block = Vec::new();
                    hpack::encode_indexed(&mut block, hpack::STATUS_200);
                    hpack::encode_literal_indexed_name(
                        &mut block,
                        hpack::CONTENT_TYPE,
                        b"application/grpc",
                    );
                    hpack::encode_literal(&mut block, b"grpc-accept-encoding", &accept);
                    status_fields(&mut block, &status);
                    self.core.send_headers(stream, block, true);
                    self.end_stream(stream, 0);
                    return;
                }
            };
        let limit = match (timeout, self.config.timeout) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        self.calls.insert(
            stream,
            ServerCall {
                reader: MessageReader::new(
                    self.config.max_message_size,
                    recv_compression,
                    Direction::Request,
                ),
                compression: codec::pick(&self.config.send_compressed, &accept),
                headers_sent: false,
                held: 0,
                owed: 0,
                deadline: limit.map(|t| self.now.saturating_add(t)),
            },
        );
        self.events.push_back(ServerEvent::Call(Call {
            stream,
            path: path.unwrap_or_default(),
            authority,
            metadata: md,
            timeout,
        }));
        if end_stream {
            self.on_end(stream);
        }
    }

    /// Answers a request that is not gRPC with a plain HTTP status and a
    /// short text body.
    ///
    /// The stream is not reset: it stays half-closed (local) until the
    /// client ends the request, whose remaining frames are still checked
    /// (stream states, flow control, trailers, content-length) and their
    /// data dropped and credited.
    fn reject_http(&mut self, stream: StreamId, status: &[u8], body: &[u8]) {
        let mut block = Vec::new();
        hpack::encode_literal_indexed_name(&mut block, hpack::STATUS, status);
        hpack::encode_literal_indexed_name(&mut block, hpack::CONTENT_TYPE, b"text/plain");
        self.core.send_headers(stream, block, false);
        self.core.send_data(stream, body.to_vec(), true);
    }

    fn on_data(&mut self, stream: StreamId, data: &[u8]) {
        let Some(call) = self.calls.get_mut(&stream) else {
            // The call is already answered: drop and credit the data.
            self.core.release(stream, data.len());
            return;
        };
        call.owed += data.len();
        call.reader.push(data);
        loop {
            match call.reader.next() {
                None => break,
                Some(Ok(message)) => {
                    call.held += message.len() + 5;
                    self.events
                        .push_back(ServerEvent::Message { stream, message });
                }
                Some(Err(status)) => {
                    self.abort(stream, status);
                    return;
                }
            }
        }
        self.settle(stream);
    }

    fn on_end(&mut self, stream: StreamId) {
        let Some(call) = self.calls.get(&stream) else {
            return;
        };
        if call.reader.has_partial() {
            self.abort(stream, codec::unexpected_eof());
        } else {
            self.events.push_back(ServerEvent::HalfClose { stream });
        }
    }

    /// Ends a call because of an invalid request.
    fn abort(&mut self, stream: StreamId, status: Status) {
        let _ = self.finish(stream, &status);
        self.events
            .push_back(ServerEvent::Aborted { stream, status });
    }

    /// Credits received bytes back unless too many wait in the queue.
    fn settle(&mut self, stream: StreamId) {
        let cap = self.config.limits().initial_window as usize;
        let Some(call) = self.calls.get_mut(&stream) else {
            return;
        };
        if call.held < cap {
            let owed = core::mem::take(&mut call.owed);
            self.core.release(stream, owed);
        }
    }
}

/// `:status: 200`, `content-type` and the encoding headers, as tonic.
fn response_headers(compression: Compression, accept: &[Compression]) -> Vec<u8> {
    let mut block = Vec::new();
    hpack::encode_indexed(&mut block, hpack::STATUS_200);
    hpack::encode_literal_indexed_name(&mut block, hpack::CONTENT_TYPE, b"application/grpc");
    if compression != Compression::Identity {
        hpack::encode_literal(&mut block, b"grpc-encoding", compression.name().as_bytes());
    }
    if let Some(value) = codec::accept_header(accept) {
        hpack::encode_literal(&mut block, b"grpc-accept-encoding", &value);
    }
    block
}

fn status_fields(block: &mut Vec<u8>, status: &Status) {
    let code = alloc::format!("{}", status.code.as_u32());
    hpack::encode_literal(block, b"grpc-status", code.as_bytes());
    if !status.message.is_empty() {
        hpack::encode_literal(
            block,
            b"grpc-message",
            &status::percent_encode(&status.message),
        );
    }
    if !status.details.is_empty() {
        hpack::encode_literal(
            block,
            b"grpc-status-details-bin",
            &metadata::base64_encode(&status.details),
        );
    }
}
