//! HTTP/2 connection core (RFC 9113), shared by [`crate::Server`] and
//! [`crate::Client`]: framing, SETTINGS, PING, GOAWAY, stream states, header
//! block assembly and HPACK, message validation (8.1, 8.2, 8.3) and flow
//! control in both directions.
//!
//! The core knows nothing about gRPC. It turns received bytes into
//! [`Event`]s and queues outgoing HEADERS and DATA per stream, sending DATA
//! only as far as the peer's windows allow. Received DATA is credited back
//! when the layer above calls [`Core::release`], so a slow reader holds the
//! peer back instead of buffering without bound.

use crate::frame::{self, error, flag, kind, setting, unpad, write_headers};
use crate::hpack::{self, Decoder};
use alloc::collections::{BTreeMap, VecDeque};
use alloc::vec::Vec;

mod stream;
mod validate;

use stream::{Out, Stream};
use validate::{BlockKind, validate};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Role {
    Client,
    Server,
}

/// Limits of the local side, announced in our SETTINGS.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    pub initial_window: u32,
    pub connection_window: u32,
    pub max_concurrent_streams: u32,
    pub max_header_list_size: u32,
}

/// What the peer did.
#[derive(Debug)]
pub(crate) enum Event {
    /// A header block. `trailers` is false for the request (server) or the
    /// final response headers (client), true for a later block. 1xx
    /// responses are not reported.
    Headers {
        stream: u32,
        fields: Vec<(Vec<u8>, Vec<u8>)>,
        end_stream: bool,
        trailers: bool,
    },
    /// DATA payload without padding. Call [`Core::release`] with its length
    /// once it is consumed.
    Data {
        stream: u32,
        data: Vec<u8>,
        end_stream: bool,
    },
    /// The stream ended abnormally: `RST_STREAM` from the peer, a stream
    /// error we detected (and answered with `RST_STREAM`), or a GOAWAY that
    /// excludes it. Nothing more is reported for it. `initiator` is h2's
    /// wording of who ended it, e.g. "stream error received".
    Reset {
        stream: u32,
        code: u32,
        initiator: &'static str,
    },
}

/// Error from [`Core::open_stream`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OpenError {
    /// The peer's `SETTINGS_MAX_CONCURRENT_STREAMS` is reached.
    TooManyStreams,
    /// GOAWAY was sent or received, or the stream ids are used up.
    Closed,
}

/// A header block collected across HEADERS and CONTINUATION frames.
struct PendingBlock {
    stream: u32,
    end_stream: bool,
    block: Vec<u8>,
    /// The HEADERS frame made the stream depend on itself: decode the block
    /// (to keep HPACK in sync), then reset the stream.
    self_dependent: bool,
}

/// How many closed stream ids are remembered, to tell "closed" from
/// "never opened" and to ignore frames racing our `RST_STREAM`.
const RECENTLY_CLOSED: usize = 256;

pub(crate) struct Core {
    role: Role,
    limits: Limits,
    input: Vec<u8>,
    output: Vec<u8>,
    preface_done: bool,
    settings_received: bool,
    decoder: Decoder,
    streams: BTreeMap<u32, Stream>,
    /// Closed streams, oldest first, with "reset by us".
    closed: VecDeque<(u32, bool)>,
    block: Option<PendingBlock>,
    events: VecDeque<Event>,
    /// Highest stream id the peer opened.
    last_peer_stream: u32,
    /// Next id for a stream we open.
    next_local_stream: u32,
    conn_send_window: i64,
    conn_recv_window: i64,
    conn_recv_released: u32,
    peer_initial_window: u32,
    peer_max_frame_size: usize,
    peer_max_concurrent: u32,
    /// The peer's first SETTINGS (without ACK) was applied.
    peer_settings_applied: bool,
    /// GOAWAY sent (Some(code)); after an error code nothing more is read.
    goaway_sent: Option<u32>,
    /// GOAWAY received: the last stream id the peer will process.
    goaway_received: Option<u32>,
}

impl Core {
    pub fn new(role: Role, limits: Limits) -> Self {
        let mut core = Self {
            role,
            limits,
            input: Vec::new(),
            output: Vec::new(),
            preface_done: false,
            settings_received: false,
            decoder: Decoder::new(hpack::DEFAULT_TABLE_SIZE),
            streams: BTreeMap::new(),
            closed: VecDeque::new(),
            block: None,
            events: VecDeque::new(),
            last_peer_stream: 0,
            next_local_stream: 1,
            conn_send_window: frame::DEFAULT_WINDOW as i64,
            conn_recv_window: frame::DEFAULT_WINDOW as i64,
            conn_recv_released: 0,
            peer_initial_window: frame::DEFAULT_WINDOW,
            peer_max_frame_size: frame::DEFAULT_MAX_FRAME_SIZE,
            // hyper's client opens at most 100 streams before the server's
            // SETTINGS say otherwise.
            peer_max_concurrent: match role {
                Role::Client => 100,
                Role::Server => u32::MAX,
            },
            goaway_sent: None,
            goaway_received: None,
            peer_settings_applied: false,
        };
        if role == Role::Client {
            core.output.extend_from_slice(frame::PREFACE);
        }
        let mut s = Vec::new();
        let mut put = |id: u16, v: u32| {
            s.extend_from_slice(&id.to_be_bytes());
            s.extend_from_slice(&v.to_be_bytes());
        };
        if role == Role::Client {
            put(setting::ENABLE_PUSH, 0);
        }
        put(
            setting::MAX_CONCURRENT_STREAMS,
            limits.max_concurrent_streams,
        );
        put(setting::INITIAL_WINDOW_SIZE, limits.initial_window);
        put(setting::MAX_HEADER_LIST_SIZE, limits.max_header_list_size);
        frame::write(&mut core.output, kind::SETTINGS, 0, 0, &s);
        if limits.connection_window > frame::DEFAULT_WINDOW {
            let inc = limits.connection_window - frame::DEFAULT_WINDOW;
            core.conn_recv_window += inc as i64;
            frame::write(
                &mut core.output,
                kind::WINDOW_UPDATE,
                0,
                0,
                &inc.to_be_bytes(),
            );
        }
        core
    }

    // ---- Output ----------------------------------------------------------

    pub fn pending_output(&self) -> &[u8] {
        &self.output
    }

    pub fn advance_output(&mut self, n: usize) {
        self.output.drain(..n);
    }

    /// True once nothing more will happen on the connection: GOAWAY with an
    /// error was sent, or one side sent GOAWAY and all streams are done.
    /// Send the remaining output, then close the transport.
    pub fn is_closed(&self) -> bool {
        match self.goaway_sent {
            Some(code) if code != error::NO_ERROR => return true,
            _ => {}
        }
        (self.goaway_sent.is_some() || self.goaway_received.is_some()) && self.streams.is_empty()
    }

    pub fn poll_event(&mut self) -> Option<Event> {
        self.events.pop_front()
    }

    // ---- Sending ----------------------------------------------------------

    /// Opens a stream (client). Its HEADERS must be sent next.
    pub fn open_stream(&mut self) -> Result<u32, OpenError> {
        if self.goaway_sent.is_some()
            || self.goaway_received.is_some()
            || self.next_local_stream > 0x7FFF_FFFF
        {
            return Err(OpenError::Closed);
        }
        let open = self.streams.values().filter(|s| s.local).count();
        if open as u64 >= self.peer_max_concurrent as u64 {
            return Err(OpenError::TooManyStreams);
        }
        let id = self.next_local_stream;
        self.next_local_stream += 2;
        self.streams.insert(
            id,
            Stream::new(self.peer_initial_window, self.limits.initial_window, true),
        );
        Ok(id)
    }

    /// True if we may still send on `stream`.
    pub fn can_send(&self, stream: u32) -> bool {
        self.streams.get(&stream).is_some_and(|s| !s.local_end)
    }

    /// True if the peer ended its side of `stream`.
    pub fn remote_ended(&self, stream: u32) -> bool {
        self.streams.get(&stream).is_none_or(|s| s.remote_end)
    }

    /// Bytes queued on `stream` that the peer's windows did not let out yet.
    pub fn queued(&self, stream: u32) -> usize {
        self.streams.get(&stream).map_or(0, |s| s.queued_bytes)
    }

    /// Queues a header block. Returns false if the stream is gone or ended.
    pub fn send_headers(&mut self, stream: u32, block: Vec<u8>, end_stream: bool) -> bool {
        let Some(s) = self.streams.get_mut(&stream) else {
            return false;
        };
        if s.local_end {
            return false;
        }
        s.local_end = end_stream;
        s.queue.push_back(Out::Headers(block, end_stream));
        self.flush();
        true
    }

    /// Queues DATA. Returns false if the stream is gone or ended.
    pub fn send_data(&mut self, stream: u32, data: Vec<u8>, end_stream: bool) -> bool {
        let Some(s) = self.streams.get_mut(&stream) else {
            return false;
        };
        if s.local_end {
            return false;
        }
        s.local_end = end_stream;
        s.queued_bytes += data.len();
        s.queue.push_back(Out::Data(data, 0, end_stream));
        self.flush();
        true
    }

    /// Resets `stream` now, dropping what is queued on it.
    pub fn reset(&mut self, stream: u32, code: u32) {
        if self.streams.remove(&stream).is_some() {
            self.write_reset(stream, code);
        }
    }

    /// Resets `stream` once everything queued on it is sent (a server that
    /// answered before the request ended, RFC 9113 8.1).
    pub fn reset_after_queue(&mut self, stream: u32, code: u32) {
        if let Some(s) = self.streams.get_mut(&stream) {
            s.local_end = true;
            s.queue.push_back(Out::Reset(code));
            self.flush();
        }
    }

    /// Credits `n` consumed bytes of received DATA back to the peer.
    pub fn release(&mut self, stream: u32, n: usize) {
        if n == 0 {
            return;
        }
        self.release_connection(n);
        let n = n as u32;
        let threshold = self.limits.initial_window / 2;
        if let Some(s) = self.streams.get_mut(&stream) {
            s.recv_released += n;
            if !s.remote_end && s.recv_released >= threshold {
                let inc = core::mem::take(&mut s.recv_released);
                s.recv_window += inc as i64;
                frame::write(
                    &mut self.output,
                    kind::WINDOW_UPDATE,
                    0,
                    stream,
                    &inc.to_be_bytes(),
                );
            }
        }
    }

    /// Credits `n` bytes to the connection window only (data of a stream
    /// that no longer takes it).
    fn release_connection(&mut self, n: usize) {
        self.conn_recv_released += n as u32;
        if self.conn_recv_released >= self.limits.connection_window / 2 {
            let inc = core::mem::take(&mut self.conn_recv_released);
            self.conn_recv_window += inc as i64;
            frame::write(
                &mut self.output,
                kind::WINDOW_UPDATE,
                0,
                0,
                &inc.to_be_bytes(),
            );
        }
    }

    /// Sends GOAWAY(`NO_ERROR`): no new streams, the open ones run to the end.
    pub fn shutdown(&mut self) {
        if self.goaway_sent.is_none() {
            self.go_away(error::NO_ERROR);
        }
    }

    fn go_away(&mut self, code: u32) {
        let mut p = Vec::with_capacity(8);
        p.extend_from_slice(&self.last_peer_stream.to_be_bytes());
        p.extend_from_slice(&code.to_be_bytes());
        frame::write(&mut self.output, kind::GOAWAY, 0, 0, &p);
        self.goaway_sent = Some(code);
        if code != error::NO_ERROR {
            self.input.clear();
            self.block = None;
            for (id, _) in core::mem::take(&mut self.streams) {
                self.events.push_back(Event::Reset {
                    stream: id,
                    code,
                    initiator: "connection error detected",
                });
            }
        }
    }

    fn write_reset(&mut self, stream: u32, code: u32) {
        frame::write(
            &mut self.output,
            kind::RST_STREAM,
            0,
            stream,
            &code.to_be_bytes(),
        );
        self.remember_closed(stream, true);
    }

    /// A stream error: `RST_STREAM` and a Reset event for the layer above.
    fn stream_error(&mut self, stream: u32, code: u32) {
        let known = self.streams.remove(&stream).is_some();
        self.write_reset(stream, code);
        if known {
            self.events.push_back(Event::Reset {
                stream,
                code,
                initiator: "stream error detected",
            });
        }
    }

    fn remember_closed(&mut self, stream: u32, reset_by_us: bool) {
        if self.closed.len() == RECENTLY_CLOSED {
            self.closed.pop_front();
        }
        self.closed.push_back((stream, reset_by_us));
    }

    /// Removes `stream` once both sides ended and its queue is empty.
    fn maybe_finish(&mut self, stream: u32) {
        let done = self
            .streams
            .get(&stream)
            .is_some_and(|s| s.local_end && s.remote_end && s.queue.is_empty());
        if done {
            self.streams.remove(&stream);
            self.remember_closed(stream, false);
        }
    }

    /// Moves queued frames to the output as far as the windows allow.
    fn flush(&mut self) {
        if matches!(self.goaway_sent, Some(c) if c != error::NO_ERROR) {
            return;
        }
        let ids: Vec<u32> = self
            .streams
            .iter()
            .filter(|(_, s)| !s.queue.is_empty())
            .map(|(&id, _)| id)
            .collect();
        for id in ids {
            self.flush_stream(id);
            self.maybe_finish(id);
        }
    }

    fn flush_stream(&mut self, id: u32) {
        let max_frame = self.peer_max_frame_size;
        loop {
            let Some(s) = self.streams.get_mut(&id) else {
                return;
            };
            let Some(front) = s.queue.front_mut() else {
                return;
            };
            match front {
                Out::Headers(..) => {
                    let Some(Out::Headers(block, end)) = s.queue.pop_front() else {
                        unreachable!()
                    };
                    write_headers(&mut self.output, id, &block, end, max_frame);
                }
                Out::Reset(code) => {
                    let code = *code;
                    self.streams.remove(&id);
                    self.write_reset(id, code);
                    return;
                }
                Out::Data(data, offset, end) => {
                    let left = data.len() - *offset;
                    let window = s.send_window.min(self.conn_send_window).max(0) as usize;
                    let n = left.min(window).min(max_frame);
                    if n == 0 && left > 0 {
                        return;
                    }
                    let last = n == left;
                    let flags = if last && *end { flag::END_STREAM } else { 0 };
                    frame::write(
                        &mut self.output,
                        kind::DATA,
                        flags,
                        id,
                        &data[*offset..*offset + n],
                    );
                    *offset += n;
                    s.send_window -= n as i64;
                    s.queued_bytes -= n;
                    self.conn_send_window -= n as i64;
                    if last {
                        s.queue.pop_front();
                    }
                }
            }
        }
    }

    // ---- Receiving --------------------------------------------------------

    /// Processes received bytes. Events become available through
    /// [`Self::poll_event`].
    pub fn receive(&mut self, data: &[u8]) {
        if matches!(self.goaway_sent, Some(c) if c != error::NO_ERROR) {
            return;
        }
        self.input.extend_from_slice(data);

        if self.role == Role::Server && !self.preface_done {
            let n = self.input.len().min(frame::PREFACE.len());
            if self.input[..n] != frame::PREFACE[..n] {
                self.go_away(error::PROTOCOL_ERROR);
                return;
            }
            if self.input.len() < frame::PREFACE.len() {
                return;
            }
            self.input.drain(..frame::PREFACE.len());
            self.preface_done = true;
        }

        let mut pos = 0;
        while self.input.len() - pos >= frame::HEADER_LEN {
            let h = frame::Header::parse(&self.input[pos..]);
            if h.len > frame::DEFAULT_MAX_FRAME_SIZE {
                self.go_away(error::FRAME_SIZE_ERROR);
                return;
            }
            if self.input.len() - pos < frame::HEADER_LEN + h.len {
                break;
            }
            let start = pos + frame::HEADER_LEN;
            let payload = self.input[start..start + h.len].to_vec();
            pos = start + h.len;
            self.on_frame(h, &payload);
            if matches!(self.goaway_sent, Some(c) if c != error::NO_ERROR) {
                return;
            }
        }
        self.input.drain(..pos);
        self.flush();
    }

    fn on_frame(&mut self, h: frame::Header, payload: &[u8]) {
        if !self.settings_received {
            // The preface continues with a SETTINGS frame (RFC 9113, 3.4).
            if h.kind != kind::SETTINGS || h.flags & flag::ACK != 0 {
                self.go_away(error::PROTOCOL_ERROR);
                return;
            }
            self.settings_received = true;
        }
        // A header block continues with CONTINUATION frames only.
        if self.block.is_some() && h.kind != kind::CONTINUATION {
            self.go_away(error::PROTOCOL_ERROR);
            return;
        }
        match h.kind {
            kind::DATA => self.on_data(h, payload),
            kind::HEADERS => self.on_headers(h, payload),
            kind::CONTINUATION => self.on_continuation(h, payload),
            kind::PRIORITY => self.on_priority(h, payload),
            kind::RST_STREAM => self.on_rst_stream(h, payload),
            kind::SETTINGS => self.on_settings(h, payload),
            kind::PUSH_PROMISE => self.go_away(error::PROTOCOL_ERROR),
            kind::PING => self.on_ping(h, payload),
            kind::GOAWAY => self.on_goaway(h, payload),
            kind::WINDOW_UPDATE => self.on_window_update(h, payload),
            _ => {} // Unknown frame types are ignored (4.1).
        }
    }

    /// Whether a stream id not in `streams` was never opened (idle).
    fn is_idle(&self, id: u32) -> bool {
        let peer_parity = match self.role {
            Role::Server => 1,
            Role::Client => 0,
        };
        if id % 2 == peer_parity {
            id > self.last_peer_stream
        } else {
            id >= self.next_local_stream
        }
    }

    /// `Some(reset_by_us)` if `id` is a recently closed stream.
    fn recently_closed(&self, id: u32) -> Option<bool> {
        self.closed
            .iter()
            .rev()
            .find(|(s, _)| *s == id)
            .map(|&(_, r)| r)
    }

    fn on_data(&mut self, h: frame::Header, payload: &[u8]) {
        if h.stream == 0 {
            self.go_away(error::PROTOCOL_ERROR);
            return;
        }
        let len = payload.len() as i64;
        if len > self.conn_recv_window {
            self.go_away(error::FLOW_CONTROL_ERROR);
            return;
        }
        self.conn_recv_window -= len;
        let Some(data) = unpad(h.flags, payload, false) else {
            self.go_away(error::PROTOCOL_ERROR);
            return;
        };
        let padding = payload.len() - data.len();
        let end_stream = h.flags & flag::END_STREAM != 0;

        let Some(s) = self.streams.get_mut(&h.stream) else {
            if self.is_idle(h.stream) {
                self.go_away(error::PROTOCOL_ERROR);
                return;
            }
            // Closed: the data is dropped, but it counts against the
            // connection window, so credit it back.
            self.release_connection(payload.len());
            if self.recently_closed(h.stream) != Some(true) {
                self.write_reset(h.stream, error::STREAM_CLOSED);
            }
            return;
        };
        if s.remote_end {
            self.release_connection(payload.len());
            self.stream_error(h.stream, error::STREAM_CLOSED);
            return;
        }
        if len > s.recv_window {
            self.release_connection(payload.len());
            self.stream_error(h.stream, error::FLOW_CONTROL_ERROR);
            return;
        }
        s.recv_window -= len;
        s.data_received += data.len() as u64;
        let too_long = s.content_length.is_some_and(|cl| s.data_received > cl);
        let too_short = end_stream && s.content_length.is_some_and(|cl| s.data_received != cl);
        if !s.headers_received || too_long || too_short {
            self.release_connection(payload.len());
            self.stream_error(h.stream, error::PROTOCOL_ERROR);
            return;
        }
        if end_stream {
            s.remote_end = true;
        }
        // Padding is consumed right away.
        self.release(h.stream, padding);
        self.events.push_back(Event::Data {
            stream: h.stream,
            data: data.to_vec(),
            end_stream,
        });
        if end_stream {
            self.maybe_finish(h.stream);
        }
    }

    fn on_headers(&mut self, h: frame::Header, payload: &[u8]) {
        if h.stream == 0 {
            self.go_away(error::PROTOCOL_ERROR);
            return;
        }
        let Some(fragment) = unpad(h.flags, payload, true) else {
            self.go_away(error::PROTOCOL_ERROR);
            return;
        };
        let mut self_dependent = false;
        if h.flags & flag::PRIORITY != 0 {
            let p = &payload[(h.flags & flag::PADDED != 0) as usize..];
            let dep = u32::from_be_bytes([p[0], p[1], p[2], p[3]]) & 0x7FFF_FFFF;
            self_dependent = dep == h.stream;
        }
        let block = PendingBlock {
            stream: h.stream,
            end_stream: h.flags & flag::END_STREAM != 0,
            block: fragment.to_vec(),
            self_dependent,
        };
        if h.flags & flag::END_HEADERS != 0 {
            self.on_block(block);
        } else {
            self.block = Some(block);
        }
    }

    fn on_continuation(&mut self, h: frame::Header, payload: &[u8]) {
        let Some(mut block) = self.block.take() else {
            self.go_away(error::PROTOCOL_ERROR);
            return;
        };
        if block.stream != h.stream {
            self.go_away(error::PROTOCOL_ERROR);
            return;
        }
        block.block.extend_from_slice(payload);
        // Bound the memory a peer can make us hold for one block.
        if block.block.len() > 2 * self.limits.max_header_list_size as usize + 4096 {
            self.go_away(error::ENHANCE_YOUR_CALM);
            return;
        }
        if h.flags & flag::END_HEADERS == 0 {
            self.block = Some(block);
        } else {
            self.on_block(block);
        }
    }

    /// Decodes a header block; on an HPACK error sends GOAWAY and returns
    /// None.
    fn decode_block(&mut self, block: &[u8]) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut fields = Vec::new();
        let result = self
            .decoder
            .decode(block, |n, v| fields.push((n.to_vec(), v.to_vec())));
        if result.is_err() {
            self.go_away(error::COMPRESSION_ERROR);
            return None;
        }
        Some(fields)
    }

    fn on_block(&mut self, block: PendingBlock) {
        let id = block.stream;
        let Some(fields) = self.decode_block(&block.block) else {
            return;
        };
        if block.self_dependent {
            self.stream_error(id, error::PROTOCOL_ERROR);
            return;
        }
        let header_size: usize = fields.iter().map(|(n, v)| n.len() + v.len() + 32).sum();

        if !self.streams.contains_key(&id) {
            let peer_parity = match self.role {
                Role::Server => 1,
                Role::Client => 0,
            };
            // Only a client opens streams (no server push).
            let peer_may_open = self.role == Role::Server && id % 2 == peer_parity;
            if !peer_may_open {
                if id % 2 == peer_parity || self.is_idle(id) {
                    self.go_away(error::PROTOCOL_ERROR);
                } else if self.recently_closed(id) != Some(true) {
                    self.go_away(error::STREAM_CLOSED);
                }
                return;
            }
            if id <= self.last_peer_stream {
                match self.recently_closed(id) {
                    Some(true) => {}
                    Some(false) => self.go_away(error::STREAM_CLOSED),
                    None => self.go_away(error::PROTOCOL_ERROR),
                }
                return;
            }
            self.last_peer_stream = id;
            if self.goaway_sent.is_some() {
                // Streams opened after our GOAWAY are not processed (6.8).
                self.write_reset(id, error::REFUSED_STREAM);
                return;
            }
            let open = self.streams.values().filter(|s| !s.local).count();
            if open >= self.limits.max_concurrent_streams as usize {
                self.write_reset(id, error::REFUSED_STREAM);
                return;
            }
            self.streams.insert(
                id,
                Stream::new(self.peer_initial_window, self.limits.initial_window, false),
            );
        }

        let s = self.streams.get_mut(&id).unwrap();
        if s.remote_end {
            self.stream_error(id, error::STREAM_CLOSED);
            return;
        }
        if header_size > self.limits.max_header_list_size as usize {
            self.stream_error(id, error::PROTOCOL_ERROR);
            return;
        }
        let trailers = s.headers_received;
        let kind = if trailers {
            BlockKind::Trailers
        } else {
            match self.role {
                Role::Server => BlockKind::Request,
                Role::Client => BlockKind::Response,
            }
        };
        let Ok(info) = validate(&fields, kind) else {
            self.stream_error(id, error::PROTOCOL_ERROR);
            return;
        };
        if trailers && !block.end_stream {
            self.stream_error(id, error::PROTOCOL_ERROR);
            return;
        }
        if info.informational {
            if block.end_stream {
                self.stream_error(id, error::PROTOCOL_ERROR);
            }
            return;
        }
        let s = self.streams.get_mut(&id).unwrap();
        if !trailers {
            s.headers_received = true;
            s.content_length = info.content_length;
        }
        if block.end_stream {
            if s.content_length.is_some_and(|cl| cl != s.data_received) {
                self.stream_error(id, error::PROTOCOL_ERROR);
                return;
            }
            s.remote_end = true;
        }
        self.events.push_back(Event::Headers {
            stream: id,
            fields,
            end_stream: block.end_stream,
            trailers,
        });
        if block.end_stream {
            self.maybe_finish(id);
        }
    }

    fn on_priority(&mut self, h: frame::Header, payload: &[u8]) {
        if h.stream == 0 {
            self.go_away(error::PROTOCOL_ERROR);
            return;
        }
        if payload.len() != 5 {
            self.stream_error(h.stream, error::FRAME_SIZE_ERROR);
            return;
        }
        let dep =
            u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]) & 0x7FFF_FFFF;
        if dep == h.stream {
            self.stream_error(h.stream, error::PROTOCOL_ERROR);
        }
    }

    fn on_rst_stream(&mut self, h: frame::Header, payload: &[u8]) {
        if h.stream == 0 {
            self.go_away(error::PROTOCOL_ERROR);
            return;
        }
        if payload.len() != 4 {
            self.go_away(error::FRAME_SIZE_ERROR);
            return;
        }
        if self.streams.remove(&h.stream).is_some() {
            let code = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
            self.remember_closed(h.stream, false);
            self.events.push_back(Event::Reset {
                stream: h.stream,
                code,
                initiator: "stream error received",
            });
        } else if self.is_idle(h.stream) {
            self.go_away(error::PROTOCOL_ERROR);
        }
    }

    fn on_settings(&mut self, h: frame::Header, payload: &[u8]) {
        if h.stream != 0 {
            self.go_away(error::PROTOCOL_ERROR);
            return;
        }
        if h.flags & flag::ACK != 0 {
            if !payload.is_empty() {
                self.go_away(error::FRAME_SIZE_ERROR);
            }
            return;
        }
        if payload.len() % 6 != 0 {
            self.go_away(error::FRAME_SIZE_ERROR);
            return;
        }
        if !self.peer_settings_applied {
            // The initial limit only holds until the peer's SETTINGS.
            self.peer_settings_applied = true;
            self.peer_max_concurrent = u32::MAX;
        }
        for s in payload.chunks(6) {
            let id = u16::from_be_bytes([s[0], s[1]]);
            let value = u32::from_be_bytes([s[2], s[3], s[4], s[5]]);
            match id {
                setting::ENABLE_PUSH if value > 1 => {
                    self.go_away(error::PROTOCOL_ERROR);
                    return;
                }
                setting::INITIAL_WINDOW_SIZE => {
                    if value > frame::MAX_WINDOW {
                        self.go_away(error::FLOW_CONTROL_ERROR);
                        return;
                    }
                    let delta = value as i64 - self.peer_initial_window as i64;
                    self.peer_initial_window = value;
                    for st in self.streams.values_mut() {
                        st.send_window += delta;
                        if st.send_window > frame::MAX_WINDOW as i64 {
                            self.go_away(error::FLOW_CONTROL_ERROR);
                            return;
                        }
                    }
                }
                setting::MAX_FRAME_SIZE => {
                    if !(frame::DEFAULT_MAX_FRAME_SIZE as u32..=frame::MAX_MAX_FRAME_SIZE)
                        .contains(&value)
                    {
                        self.go_away(error::PROTOCOL_ERROR);
                        return;
                    }
                    self.peer_max_frame_size = value as usize;
                }
                setting::MAX_CONCURRENT_STREAMS => self.peer_max_concurrent = value,
                // HEADER_TABLE_SIZE: our encoder never indexes, so any size
                // fits. MAX_HEADER_LIST_SIZE is advisory. Unknown ids are
                // ignored (6.5.2).
                _ => {}
            }
        }
        frame::write(&mut self.output, kind::SETTINGS, flag::ACK, 0, &[]);
    }

    fn on_ping(&mut self, h: frame::Header, payload: &[u8]) {
        if h.stream != 0 {
            self.go_away(error::PROTOCOL_ERROR);
        } else if payload.len() != 8 {
            self.go_away(error::FRAME_SIZE_ERROR);
        } else if h.flags & flag::ACK == 0 {
            frame::write(&mut self.output, kind::PING, flag::ACK, 0, payload);
        }
    }

    fn on_goaway(&mut self, h: frame::Header, payload: &[u8]) {
        if h.stream != 0 {
            self.go_away(error::PROTOCOL_ERROR);
            return;
        }
        if payload.len() < 8 {
            self.go_away(error::FRAME_SIZE_ERROR);
            return;
        }
        let last =
            u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]) & 0x7FFF_FFFF;
        let code = u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);
        self.goaway_received = Some(last);
        // Streams we opened above `last` were not processed by the peer.
        let refused: Vec<u32> = self
            .streams
            .iter()
            .filter(|(id, s)| s.local && **id > last)
            .map(|(&id, _)| id)
            .collect();
        // As in h2, they fail with the GOAWAY's error code.
        for id in refused {
            self.streams.remove(&id);
            self.remember_closed(id, true);
            self.events.push_back(Event::Reset {
                stream: id,
                code,
                initiator: "connection error received",
            });
        }
        if code != error::NO_ERROR {
            // The peer is closing because of an error: nothing more comes.
            for (id, _) in core::mem::take(&mut self.streams) {
                self.events.push_back(Event::Reset {
                    stream: id,
                    code,
                    initiator: "connection error received",
                });
            }
        }
    }

    fn on_window_update(&mut self, h: frame::Header, payload: &[u8]) {
        if payload.len() != 4 {
            self.go_away(error::FRAME_SIZE_ERROR);
            return;
        }
        let inc =
            u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]) & 0x7FFF_FFFF;
        if h.stream == 0 {
            if inc == 0 {
                self.go_away(error::PROTOCOL_ERROR);
                return;
            }
            self.conn_send_window += inc as i64;
            if self.conn_send_window > frame::MAX_WINDOW as i64 {
                self.go_away(error::FLOW_CONTROL_ERROR);
            }
            return;
        }
        let Some(s) = self.streams.get_mut(&h.stream) else {
            if self.is_idle(h.stream) {
                self.go_away(error::PROTOCOL_ERROR);
            }
            return;
        };
        if inc == 0 {
            self.stream_error(h.stream, error::PROTOCOL_ERROR);
            return;
        }
        s.send_window += inc as i64;
        if s.send_window > frame::MAX_WINDOW as i64 {
            self.stream_error(h.stream, error::FLOW_CONTROL_ERROR);
        }
    }
}
