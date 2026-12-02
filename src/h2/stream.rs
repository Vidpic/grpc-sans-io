//! Per-stream state of the connection core: windows, the send queue and
//! what each side has sent.

use alloc::collections::VecDeque;
use alloc::vec::Vec;

pub(super) enum Out {
    Headers(Vec<u8>, bool),
    Data(Vec<u8>, usize, bool),
    Reset(u32),
}

pub(super) struct Stream {
    pub send_window: i64,
    pub recv_window: i64,
    /// Received bytes released by the layer above, not yet announced.
    pub recv_released: u32,
    pub queue: VecDeque<Out>,
    pub queued_bytes: usize,
    /// We sent (or queued) `END_STREAM`.
    pub local_end: bool,
    /// The peer sent `END_STREAM`.
    pub remote_end: bool,
    /// The request (server) or final response headers (client) arrived.
    pub headers_received: bool,
    pub content_length: Option<u64>,
    pub data_received: u64,
    /// Opened by us (client) rather than the peer.
    pub local: bool,
}

impl Stream {
    pub(super) fn new(send_window: u32, recv_window: u32, local: bool) -> Self {
        Self {
            send_window: send_window as i64,
            recv_window: recv_window as i64,
            recv_released: 0,
            queue: VecDeque::new(),
            queued_bytes: 0,
            local_end: false,
            remote_end: false,
            headers_received: false,
            content_length: None,
            data_received: 0,
            local,
        }
    }
}
