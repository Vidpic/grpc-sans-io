//! gRPC client: unary and streaming calls on one HTTP/2 connection.

use crate::codec::{self, Compression, Direction, MessageReader};
use crate::frame::error;
use crate::h2::{Core, Event, Limits, OpenError, Role};
use crate::hpack;
use crate::metadata::{self, Metadata};
use crate::status::{self, Code, Status};
use crate::{SendError, StreamId};
use alloc::collections::{BTreeMap, VecDeque};
use alloc::string::String;
use alloc::vec::Vec;
use core::time::Duration;

/// Client settings.
#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// `:authority` of every call, e.g. `192.168.1.20:50051`.
    pub authority: String,
    /// `:scheme`: `http`, or `https` when the transport is TLS.
    pub scheme: &'static str,
    /// `user-agent`, if any.
    pub user_agent: Option<String>,
    /// Largest response message accepted; larger ones end the call with
    /// `OUT_OF_RANGE`. Default 4 MiB, as tonic.
    pub max_message_size: usize,
    /// Receive window per stream (at least 65535; default 2 MiB, as hyper).
    pub initial_window: u32,
    /// Receive window of the whole connection (at least 65535; default
    /// 5 MiB, as hyper).
    pub connection_window: u32,
    /// `SETTINGS_MAX_HEADER_LIST_SIZE` (default 16 KiB, as hyper).
    pub max_header_list_size: u32,
    /// Encoding for request messages (tonic's `send_compressed`). The
    /// server must accept it, or it answers `UNIMPLEMENTED`.
    pub send_compressed: Option<Compression>,
    /// Encodings accepted for responses (tonic's `accept_compressed`),
    /// announced in `grpc-accept-encoding`.
    pub accept_compressed: Vec<Compression>,
    /// Deadline for every call without its own (tonic's
    /// `Endpoint::timeout`). Needs [`Client::handle_timeout`].
    pub timeout: Option<Duration>,
}

impl ClientConfig {
    /// Settings for calls to `authority`: plain `http`, a
    /// `grpc-sans-io/<version>` user agent, no compression, no default
    /// deadline, and the limits given on each field.
    pub fn new(authority: impl Into<String>) -> Self {
        Self {
            authority: authority.into(),
            scheme: "http",
            user_agent: Some(String::from(concat!(
                "grpc-sans-io/",
                env!("CARGO_PKG_VERSION")
            ))),
            max_message_size: 4 * 1024 * 1024,
            initial_window: 2 * 1024 * 1024,
            connection_window: 5 * 1024 * 1024,
            max_header_list_size: 16 * 1024,
            send_compressed: None,
            accept_compressed: Vec::new(),
            timeout: None,
        }
    }
}

/// Error from [`Client::start_call`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartError {
    /// The server's `SETTINGS_MAX_CONCURRENT_STREAMS` is reached; wait for a
    /// call to finish.
    TooManyStreams,
    /// The connection is going away; open a new one.
    Closed,
}

/// What happened on a call.
#[derive(Debug)]
pub enum ClientEvent {
    /// The response headers arrived.
    Headers {
        /// The call.
        stream: StreamId,
        /// The server's custom metadata.
        metadata: Metadata,
    },
    /// A response message arrived.
    Message {
        /// The call.
        stream: StreamId,
        /// The message, decompressed and without the length prefix.
        message: Vec<u8>,
    },
    /// The call ended. Nothing more is reported for it.
    Finished {
        /// The call.
        stream: StreamId,
        /// The server's status, or the one the client gave the call when
        /// it failed locally (deadline, reset, malformed response).
        status: Status,
        /// The server's custom trailing metadata.
        trailers: Metadata,
    },
}

struct ClientCall {
    reader: Option<MessageReader>,
    held: usize,
    owed: usize,
    /// When the call times out, until the response headers arrive (tonic's
    /// deadline covers the wait for the response, not its body).
    deadline: Option<Duration>,
}

/// The client side of one HTTP/2 connection.
///
/// Sans-IO: start calls with [`Self::start_call`] (or [`Self::unary`]), send
/// what [`Self::pending_output`] returns, feed received bytes into
/// [`Self::receive`] and handle [`Self::poll_event`].
pub struct Client {
    core: Core,
    config: ClientConfig,
    calls: BTreeMap<StreamId, ClientCall>,
    events: VecDeque<ClientEvent>,
    now: Duration,
}

impl Client {
    /// Starts a connection; the preface and SETTINGS are queued right away.
    pub fn new(config: ClientConfig) -> Self {
        let limits = Limits {
            initial_window: config.initial_window.max(65_535),
            connection_window: config.connection_window.max(65_535),
            // The server cannot open streams (no push), so this is moot.
            max_concurrent_streams: 0,
            max_header_list_size: config.max_header_list_size,
        };
        Self {
            core: Core::new(Role::Client, limits),
            config,
            calls: BTreeMap::new(),
            events: VecDeque::new(),
            now: Duration::ZERO,
        }
    }

    /// Advances the client's clock to `now` (any monotonic time) and ends
    /// every call whose deadline passed before its response headers came:
    /// the stream is reset and the call finishes with `CANCELLED` "Timeout
    /// expired", as in tonic. Call it before [`Self::start_call`] and
    /// again at [`Self::next_timeout`].
    pub fn handle_timeout(&mut self, now: Duration) {
        self.now = self.now.max(now);
        let expired: Vec<StreamId> = self
            .calls
            .iter()
            .filter(|(_, c)| c.deadline.is_some_and(|d| d <= self.now))
            .map(|(&id, _)| id)
            .collect();
        for stream in expired {
            self.fail(stream, Status::timeout_expired());
        }
    }

    /// The earliest deadline of a call still waiting for its response.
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

    /// Bytes queued on `stream` that the server's flow-control window did
    /// not let out yet.
    pub fn queued(&self, stream: StreamId) -> usize {
        self.core.queued(stream)
    }

    /// Starts a call to `path` (`/package.Service/Method`). Send messages
    /// with [`Self::send_message`], then [`Self::close_send`].
    ///
    /// # Errors
    ///
    /// [`StartError`] if the connection takes no new call right now.
    pub fn start_call(
        &mut self,
        path: &str,
        metadata: &Metadata,
        timeout: Option<Duration>,
    ) -> Result<StreamId, StartError> {
        let stream = self.core.open_stream().map_err(|e| match e {
            OpenError::TooManyStreams => StartError::TooManyStreams,
            OpenError::Closed => StartError::Closed,
        })?;
        let mut block = Vec::new();
        hpack::encode_indexed(&mut block, hpack::METHOD_POST);
        let scheme = match self.config.scheme {
            "https" => hpack::SCHEME_HTTPS,
            _ => hpack::SCHEME_HTTP,
        };
        if self.config.scheme == "http" || self.config.scheme == "https" {
            hpack::encode_indexed(&mut block, scheme);
        } else {
            hpack::encode_literal(&mut block, b":scheme", self.config.scheme.as_bytes());
        }
        hpack::encode_literal_indexed_name(&mut block, hpack::PATH, path.as_bytes());
        hpack::encode_literal_indexed_name(
            &mut block,
            hpack::AUTHORITY,
            self.config.authority.as_bytes(),
        );
        hpack::encode_literal_indexed_name(&mut block, hpack::CONTENT_TYPE, b"application/grpc");
        hpack::encode_literal(&mut block, b"te", b"trailers");
        if let Some(t) = timeout {
            hpack::encode_literal(&mut block, b"grpc-timeout", &metadata::encode_timeout(t));
        }
        let c = self.send_compression();
        if c != Compression::Identity {
            hpack::encode_literal(&mut block, b"grpc-encoding", c.name().as_bytes());
        }
        if let Some(value) = codec::accept_header(&self.config.accept_compressed) {
            hpack::encode_literal(&mut block, b"grpc-accept-encoding", &value);
        }
        if let Some(ua) = &self.config.user_agent {
            hpack::encode_literal_indexed_name(&mut block, hpack::USER_AGENT, ua.as_bytes());
        }
        metadata.encode(&mut block);
        self.core.send_headers(stream, block, false);
        let timeout = timeout.or(self.config.timeout);
        self.calls.insert(
            stream,
            ClientCall {
                reader: None,
                held: 0,
                owed: 0,
                deadline: timeout.map(|t| self.now.saturating_add(t)),
            },
        );
        Ok(stream)
    }

    /// Starts a unary call: sends `message` and half-closes.
    ///
    /// # Errors
    ///
    /// [`StartError`] if the connection takes no new call right now.
    pub fn unary(
        &mut self,
        path: &str,
        metadata: &Metadata,
        timeout: Option<Duration>,
        message: &[u8],
    ) -> Result<StreamId, StartError> {
        let stream = self.start_call(path, metadata, timeout)?;
        let _ = self.send_message(stream, message);
        let _ = self.close_send(stream);
        Ok(stream)
    }

    /// Sends a request message.
    ///
    /// # Errors
    ///
    /// [`SendError::UnknownStream`] if the call finished or never existed,
    /// [`SendError::Closed`] if it is already half-closed.
    pub fn send_message(&mut self, stream: StreamId, message: &[u8]) -> Result<(), SendError> {
        if !self.calls.contains_key(&stream) {
            return Err(SendError::UnknownStream);
        }
        let c = self.send_compression();
        if self
            .core
            .send_data(stream, codec::encode(message, c), false)
        {
            Ok(())
        } else {
            Err(SendError::Closed)
        }
    }

    /// Half-closes the call: no more request messages.
    ///
    /// # Errors
    ///
    /// [`SendError::UnknownStream`] if the call finished or never existed,
    /// [`SendError::Closed`] if it is already half-closed.
    pub fn close_send(&mut self, stream: StreamId) -> Result<(), SendError> {
        if !self.calls.contains_key(&stream) {
            return Err(SendError::UnknownStream);
        }
        if self.core.send_data(stream, Vec::new(), true) {
            Ok(())
        } else {
            Err(SendError::Closed)
        }
    }

    /// Cancels the call (`RST_STREAM` with `CANCEL`). No event follows for it.
    pub fn cancel(&mut self, stream: StreamId) {
        if let Some(call) = self.calls.remove(&stream) {
            self.core.release(stream, call.owed);
            self.core.reset(stream, error::CANCEL);
        }
    }

    /// The next event.
    pub fn poll_event(&mut self) -> Option<ClientEvent> {
        let event = self.events.pop_front()?;
        if let ClientEvent::Message { stream, message } = &event {
            let stream = *stream;
            let size = message.len() + 5;
            if let Some(call) = self.calls.get_mut(&stream) {
                call.held = call.held.saturating_sub(size);
            }
            self.settle(stream);
        }
        Some(event)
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
                    trailers,
                } => {
                    if trailers || end_stream {
                        self.on_trailers(stream, fields, !trailers);
                    } else {
                        self.on_headers(stream, fields);
                    }
                }
                Event::Data {
                    stream,
                    data,
                    end_stream,
                } => {
                    self.on_data(stream, &data);
                    if end_stream {
                        // No trailers: tonic takes a 200 response as OK.
                        self.on_trailers(stream, Vec::new(), false);
                    }
                }
                Event::Reset {
                    stream,
                    code,
                    initiator,
                } => {
                    let status = crate::status::from_h2_reset(code, initiator);
                    self.end(stream, status, Metadata::new());
                }
            }
        }
    }

    fn on_headers(&mut self, stream: StreamId, fields: Vec<(Vec<u8>, Vec<u8>)>) {
        if !self.calls.contains_key(&stream) {
            return;
        }
        let mut http_status: &[u8] = b"";
        let mut encoding = None;
        let mut grpc_status = None;
        let mut md = Metadata::new();
        for (name, value) in &fields {
            match name.as_slice() {
                b":status" => http_status = value,
                b"grpc-encoding" => encoding = Some(value.as_slice()),
                b"grpc-status" => grpc_status = Some(value.as_slice()),
                b"content-type" | b"grpc-message" | b"grpc-status-details-bin" => {}
                _ => md.push_received(name, value),
            }
        }
        // The order of tonic's checks: encoding, then a status in the
        // headers, then the HTTP status.
        let encoding = match codec::received_encoding(&self.config.accept_compressed, encoding) {
            Ok(c) => c,
            Err((status, _)) => {
                self.fail(stream, status);
                return;
            }
        };
        if grpc_status.is_some_and(|s| status::parse_code(s) != Code::Ok) {
            let status = status_from_fields(&fields);
            self.fail(stream, status);
            return;
        }
        if http_status != b"200" {
            self.fail(stream, http_status_error(http_status));
            return;
        }
        let max = self.config.max_message_size;
        if let Some(call) = self.calls.get_mut(&stream) {
            call.reader = Some(MessageReader::new(max, encoding, Direction::Response));
            call.deadline = None;
        }
        self.events.push_back(ClientEvent::Headers {
            stream,
            metadata: md,
        });
    }

    /// Trailers, or a trailers-only response (`only`), as tonic's
    /// `infer_grpc_status`.
    fn on_trailers(&mut self, stream: StreamId, fields: Vec<(Vec<u8>, Vec<u8>)>, only: bool) {
        let Some(call) = self.calls.get(&stream) else {
            return;
        };
        let partial = call.reader.as_ref().is_some_and(|r| r.has_partial());
        let mut http_status: &[u8] = b"200";
        let mut has_status = false;
        let mut md = Metadata::new();
        for (name, value) in &fields {
            match name.as_slice() {
                b":status" => http_status = value,
                b"grpc-status" => has_status = true,
                b"content-type"
                | b"grpc-message"
                | b"grpc-status-details-bin"
                | b"grpc-encoding" => {}
                _ => md.push_received(name, value),
            }
        }
        let status = if partial {
            codec::unexpected_eof()
        } else if has_status {
            status_from_fields(&fields)
        } else if only && http_status != b"200" {
            http_status_error(http_status)
        } else {
            // A 200 response without grpc-status ends the call normally in
            // tonic (hyperium/tonic#681).
            Status::ok()
        };
        self.end(stream, status, md);
    }

    fn on_data(&mut self, stream: StreamId, data: &[u8]) {
        let Some(call) = self.calls.get_mut(&stream) else {
            self.core.release(stream, data.len());
            return;
        };
        call.owed += data.len();
        let Some(reader) = call.reader.as_mut() else {
            return;
        };
        reader.push(data);
        loop {
            match reader.next() {
                None => break,
                Some(Ok(message)) => {
                    call.held += message.len() + 5;
                    self.events
                        .push_back(ClientEvent::Message { stream, message });
                }
                Some(Err(status)) => {
                    self.fail(stream, status);
                    return;
                }
            }
        }
        self.settle(stream);
    }

    /// Ends a call because of a bad response, and resets its stream.
    fn fail(&mut self, stream: StreamId, status: Status) {
        if self.calls.contains_key(&stream) {
            self.end(stream, status, Metadata::new());
            self.core.reset(stream, error::CANCEL);
        }
    }

    fn end(&mut self, stream: StreamId, status: Status, trailers: Metadata) {
        let Some(call) = self.calls.remove(&stream) else {
            return;
        };
        self.core.release(stream, call.owed);
        if self.core.can_send(stream) {
            // The server is done; stop sending.
            self.core.reset(stream, error::CANCEL);
        }
        self.events.push_back(ClientEvent::Finished {
            stream,
            status,
            trailers,
        });
    }

    fn settle(&mut self, stream: StreamId) {
        let cap = self.config.initial_window.max(65_535) as usize;
        let Some(call) = self.calls.get_mut(&stream) else {
            return;
        };
        if call.held < cap {
            let owed = core::mem::take(&mut call.owed);
            self.core.release(stream, owed);
        }
    }
}

impl Client {
    fn send_compression(&self) -> Compression {
        match self.config.send_compressed {
            Some(c) if c.is_supported() => c,
            _ => Compression::Identity,
        }
    }
}

/// The status of a block with `grpc-status`, as tonic's
/// `Status::from_header_map`.
fn status_from_fields(fields: &[(Vec<u8>, Vec<u8>)]) -> Status {
    let get = |n: &[u8]| {
        fields
            .iter()
            .find(|(k, _)| k == n)
            .map(|(_, v)| v.as_slice())
    };
    let code = get(b"grpc-status").map_or(Code::Unknown, status::parse_code);
    let message = match get(b"grpc-message").map(status::percent_decode) {
        None => Ok(String::new()),
        Some(m) => m,
    };
    let details = get(b"grpc-status-details-bin")
        .and_then(metadata::base64_decode)
        .unwrap_or_default();
    match message {
        Ok(message) => Status::with_details(code, message, details),
        Err(e) => Status::with_details(
            Code::Unknown,
            alloc::format!("Error deserializing status message header: {e}"),
            details,
        ),
    }
}

/// The status for a non-200 response without `grpc-status`, as tonic.
fn http_status_error(http_status: &[u8]) -> Status {
    let code = parse_http_status(http_status);
    Status::new(
        Code::from_http_status(code),
        alloc::format!("grpc-status header missing, mapped from HTTP status code {code}"),
    )
}

fn parse_http_status(s: &[u8]) -> u16 {
    core::str::from_utf8(s)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0)
}
