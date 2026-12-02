//! Helpers shared by the fuzz targets.

use grpc_sans_io::hpack::Decoder;

/// The client connection preface.
pub const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
/// An empty SETTINGS frame.
pub const SETTINGS: &[u8] = &[0, 0, 0, 4, 0, 0, 0, 0, 0];

/// Splits fuzz input into receive chunks: the first byte sets the chunk
/// size (0: everything at once).
pub fn chunks(data: &[u8]) -> impl Iterator<Item = &[u8]> {
    let (size, rest) = match data.split_first() {
        Some((&0, rest)) => (rest.len().max(1), rest),
        Some((&b, rest)) => (b as usize, rest),
        None => (1, data),
    };
    rest.chunks(size)
}

/// Checks that the output of one endpoint is a sequence of well-formed
/// frames, all on stream 0 or client streams (odd), and that its header
/// blocks are contiguous and decode. The decoder follows the sender's HPACK
/// state across calls. Feed it output without the client preface.
pub struct OutputChecker {
    decoder: Decoder,
    /// Stream of the header block in progress (CONTINUATION expected).
    block: Option<(u32, Vec<u8>)>,
    /// Output not yet checked (a frame split across calls).
    buf: Vec<u8>,
}

impl Default for OutputChecker {
    fn default() -> Self {
        Self {
            decoder: Decoder::new(4096),
            block: None,
            buf: Vec::new(),
        }
    }
}

impl OutputChecker {
    pub fn push(&mut self, out: &[u8]) {
        self.buf.extend_from_slice(out);
        let mut pos = 0;
        while self.buf.len() - pos >= 9 {
            let b = &self.buf[pos..];
            let len = u32::from_be_bytes([0, b[0], b[1], b[2]]) as usize;
            let (kind, flags) = (b[3], b[4]);
            let stream = u32::from_be_bytes([b[5], b[6], b[7], b[8]]);
            assert_eq!(stream & 0x8000_0000, 0, "reserved bit set");
            assert!(self.buf.len() - pos >= 9 + len, "partial frame in output");
            let payload = &self.buf[pos + 9..pos + 9 + len];
            if let Some((s, _)) = &self.block {
                assert!(kind == 0x9 && stream == *s, "header block interrupted");
            }
            match kind {
                0x0 => assert!(stream != 0 && stream % 2 == 1, "DATA on stream {stream}"),
                0x1 | 0x9 => {
                    assert!(stream != 0 && stream % 2 == 1, "HEADERS on stream {stream}");
                    let mut block = match self.block.take() {
                        Some((_, b)) => b,
                        None => {
                            assert_eq!(kind, 0x1, "CONTINUATION without HEADERS");
                            Vec::new()
                        }
                    };
                    block.extend_from_slice(payload);
                    if flags & 0x4 != 0 {
                        self.decoder
                            .decode(&block, |_, _| {})
                            .expect("sent header block decodes");
                    } else {
                        self.block = Some((stream, block));
                    }
                }
                0x3 => assert!(stream != 0 && len == 4, "RST_STREAM"),
                0x4 => assert!(stream == 0 && len.is_multiple_of(6), "SETTINGS"),
                0x6 => assert!(stream == 0 && len == 8, "PING"),
                0x7 => assert!(stream == 0 && len == 8, "GOAWAY"),
                0x8 => {
                    assert!(len == 4, "WINDOW_UPDATE length");
                    let inc = u32::from_be_bytes(payload.try_into().unwrap());
                    assert!(
                        inc != 0 && inc <= 0x7FFF_FFFF,
                        "WINDOW_UPDATE increment {inc}"
                    );
                }
                k => panic!("unexpected frame type {k}"),
            }
            pos += 9 + len;
        }
        self.buf.drain(..pos);
    }
}
