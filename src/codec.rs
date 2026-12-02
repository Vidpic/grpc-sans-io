//! gRPC message framing (the 5-byte length prefix) and message
//! compression. Errors carry the codes and messages tonic uses.

use crate::status::Status;
use alloc::format;
use alloc::vec::Vec;

/// A message encoding (`grpc-encoding`). `Gzip` and `Deflate` need the
/// `compression` feature; without it only `Identity` is supported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    /// No compression.
    Identity,
    /// gzip (RFC 1952).
    Gzip,
    /// zlib-wrapped deflate (RFC 1950), as gRPC's `deflate`.
    Deflate,
}

impl Compression {
    /// The `grpc-encoding` name.
    pub fn name(self) -> &'static str {
        match self {
            Compression::Identity => "identity",
            Compression::Gzip => "gzip",
            Compression::Deflate => "deflate",
        }
    }

    /// The encoding of a `grpc-encoding` name, if it is one of these.
    pub fn from_name(name: &[u8]) -> Option<Self> {
        match name {
            b"identity" => Some(Compression::Identity),
            b"gzip" => Some(Compression::Gzip),
            b"deflate" => Some(Compression::Deflate),
            _ => None,
        }
    }

    /// True if this build can compress and decompress with it.
    pub fn is_supported(self) -> bool {
        self == Compression::Identity || cfg!(feature = "compression")
    }
}

/// The usable entries of an encoding list: supported, not identity.
fn usable(enabled: &[Compression]) -> impl Iterator<Item = Compression> + '_ {
    enabled
        .iter()
        .copied()
        .filter(|c| *c != Compression::Identity && c.is_supported())
}

/// The `grpc-accept-encoding` value for `enabled` (e.g. `gzip,identity`),
/// or None if no encoding is enabled, as tonic.
pub(crate) fn accept_header(enabled: &[Compression]) -> Option<Vec<u8>> {
    let mut value = Vec::new();
    for c in usable(enabled) {
        value.extend_from_slice(c.name().as_bytes());
        value.push(b',');
    }
    if value.is_empty() {
        return None;
    }
    value.extend_from_slice(b"identity");
    Some(value)
}

/// The encoding for sending: the first entry of the peer's
/// `grpc-accept-encoding` that is in `enabled`, as tonic.
pub(crate) fn pick(enabled: &[Compression], accept: &[u8]) -> Compression {
    accept
        .split(|&b| b == b',')
        .filter_map(|e| Compression::from_name(e.trim_ascii()))
        .find(|c| usable(enabled).any(|u| u == *c))
        .unwrap_or(Compression::Identity)
}

/// The encoding of received messages from a `grpc-encoding` value, or the
/// `UNIMPLEMENTED` status (with `grpc-accept-encoding` to send) tonic
/// answers for one that is not enabled.
pub(crate) fn received_encoding(
    enabled: &[Compression],
    name: Option<&[u8]>,
) -> Result<Compression, (Status, Vec<u8>)> {
    let Some(name) = name else {
        return Ok(Compression::Identity);
    };
    match Compression::from_name(name) {
        Some(Compression::Identity) => Ok(Compression::Identity),
        Some(c) if usable(enabled).any(|u| u == c) => Ok(c),
        _ => {
            let shown = match core::str::from_utf8(name) {
                Ok(s) => alloc::string::String::from(s),
                Err(_) => format!("{name:?}"),
            };
            let status = Status::unimplemented(format!(
                "Content is compressed with `{shown}` which isn't supported"
            ));
            let accept = accept_header(enabled).unwrap_or_else(|| b"identity".to_vec());
            Err((status, accept))
        }
    }
}

/// Which side reads: the wording of tonic's errors depends on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Direction {
    /// The server reads requests.
    Request,
    /// The client reads a response (after `:status: 200`).
    Response,
}

impl Direction {
    fn suffix(self) -> &'static str {
        match self {
            Direction::Request => ", while sending request",
            Direction::Response => ", while receiving response with status: 200 OK",
        }
    }
}

/// The status for a stream that ends inside a message.
pub(crate) fn unexpected_eof() -> Status {
    Status::internal("Unexpected EOF decoding stream.")
}

/// Frames a message: flag, 4-byte length, body.
pub(crate) fn encode(message: &[u8], compression: Compression) -> Vec<u8> {
    let body;
    let (flag, body) = match compression {
        Compression::Identity => (0u8, message),
        c => {
            body = compress(c, message);
            (1u8, body.as_slice())
        }
    };
    let mut out = Vec::with_capacity(body.len() + 5);
    out.push(flag);
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

/// Collects DATA payloads and splits them into messages.
pub(crate) struct MessageReader {
    buf: Vec<u8>,
    max: usize,
    compression: Compression,
    direction: Direction,
}

impl MessageReader {
    pub fn new(max: usize, compression: Compression, direction: Direction) -> Self {
        Self {
            buf: Vec::new(),
            max,
            compression,
            direction,
        }
    }

    pub fn push(&mut self, data: &[u8]) {
        self.buf.extend_from_slice(data);
    }

    /// True if bytes of an incomplete message are buffered.
    pub fn has_partial(&self) -> bool {
        !self.buf.is_empty()
    }

    /// The next complete message, if there is one. After an error the
    /// reader is unusable.
    pub fn next(&mut self) -> Option<Result<Vec<u8>, Status>> {
        if self.buf.len() < 5 {
            return None;
        }
        let flag = self.buf[0];
        if flag > 1 {
            self.buf.clear();
            let tail = match self.direction {
                Direction::Request => ", while sending request",
                Direction::Response => " while receiving response with status: 200 OK",
            };
            return Some(Err(Status::internal(format!(
                "protocol error: received message with invalid compression flag: {flag} (valid flags are 0 and 1){tail}"
            ))));
        }
        if flag == 1 && self.compression == Compression::Identity {
            self.buf.clear();
            return Some(Err(Status::internal(
                "protocol error: received message with compressed-flag but no grpc-encoding was specified",
            )));
        }
        let len = u32::from_be_bytes([self.buf[1], self.buf[2], self.buf[3], self.buf[4]]) as usize;
        if len > self.max {
            self.buf.clear();
            return Some(Err(too_large(len, self.max)));
        }
        if self.buf.len() < 5 + len {
            return None;
        }
        let body: Vec<u8> = self.buf.drain(..5 + len).skip(5).collect();
        if flag == 0 {
            return Some(Ok(body));
        }
        Some(
            decompress(self.compression, &body, self.max).map_err(|e| match e {
                DecompressError::TooLarge => Status::out_of_range(format!(
                    "Error, decompressed message length too large, the limit is: {} bytes",
                    self.max
                )),
                DecompressError::Corrupt(what) => Status::internal(format!(
                    "Error decompressing: {what}{}",
                    self.direction.suffix()
                )),
            }),
        )
    }
}

fn too_large(len: usize, limit: usize) -> Status {
    Status::out_of_range(format!(
        "Error, decoded message length too large: found {len} bytes, the limit is: {limit} bytes"
    ))
}

#[cfg_attr(not(feature = "compression"), allow(dead_code))]
enum DecompressError {
    /// Larger than the message limit once decompressed. tonic has no limit
    /// there; this one guards against compression bombs.
    TooLarge,
    /// The wording of the flate2 error tonic reports.
    Corrupt(&'static str),
}

#[cfg(feature = "compression")]
fn compress(c: Compression, data: &[u8]) -> Vec<u8> {
    use miniz_oxide::deflate::{compress_to_vec, compress_to_vec_zlib};
    const LEVEL: u8 = 6;
    match c {
        Compression::Identity => data.to_vec(),
        Compression::Deflate => compress_to_vec_zlib(data, LEVEL),
        Compression::Gzip => {
            let mut out = Vec::with_capacity(data.len() / 2 + 18);
            // ID1 ID2 CM=deflate FLG=0 MTIME=0 XFL=0 OS=unknown
            out.extend_from_slice(&[0x1F, 0x8B, 8, 0, 0, 0, 0, 0, 0, 0xFF]);
            out.extend_from_slice(&compress_to_vec(data, LEVEL));
            out.extend_from_slice(&crc32(data).to_le_bytes());
            out.extend_from_slice(&(data.len() as u32).to_le_bytes());
            out
        }
    }
}

#[cfg(not(feature = "compression"))]
fn compress(_: Compression, data: &[u8]) -> Vec<u8> {
    data.to_vec()
}

#[cfg(feature = "compression")]
fn decompress(c: Compression, data: &[u8], max: usize) -> Result<Vec<u8>, DecompressError> {
    use miniz_oxide::inflate::{
        TINFLStatus, decompress_to_vec_with_limit, decompress_to_vec_zlib_with_limit,
    };
    let map = |e: miniz_oxide::inflate::DecompressError| match e.status {
        TINFLStatus::HasMoreOutput => DecompressError::TooLarge,
        _ => DecompressError::Corrupt("corrupt deflate stream"),
    };
    match c {
        Compression::Identity => Ok(data.to_vec()),
        Compression::Deflate => decompress_to_vec_zlib_with_limit(data, max).map_err(map),
        Compression::Gzip => {
            let body = gzip_body(data).ok_or(DecompressError::Corrupt("invalid gzip header"))?;
            let out = decompress_to_vec_with_limit(body, max).map_err(map)?;
            let t = &data[data.len() - 8..];
            let crc = u32::from_le_bytes([t[0], t[1], t[2], t[3]]);
            let size = u32::from_le_bytes([t[4], t[5], t[6], t[7]]);
            if crc != crc32(&out) || size != out.len() as u32 {
                return Err(DecompressError::Corrupt(
                    "corrupt gzip stream does not have a matching checksum",
                ));
            }
            Ok(out)
        }
    }
}

#[cfg(not(feature = "compression"))]
fn decompress(_: Compression, _: &[u8], _: usize) -> Result<Vec<u8>, DecompressError> {
    Err(DecompressError::Corrupt("compression is not built in"))
}

/// The deflate data of a gzip member (RFC 1952), without header and the
/// 8-byte trailer.
#[cfg(feature = "compression")]
fn gzip_body(data: &[u8]) -> Option<&[u8]> {
    const FHCRC: u8 = 0x02;
    const FEXTRA: u8 = 0x04;
    const FNAME: u8 = 0x08;
    const FCOMMENT: u8 = 0x10;
    if data.len() < 18 || data[0] != 0x1F || data[1] != 0x8B || data[2] != 8 {
        return None;
    }
    let flags = data[3];
    let end = data.len() - 8;
    let mut pos = 10;
    if flags & FEXTRA != 0 {
        let xlen = u16::from_le_bytes([*data.get(pos)?, *data.get(pos + 1)?]) as usize;
        pos += 2 + xlen;
    }
    for f in [FNAME, FCOMMENT] {
        if flags & f != 0 {
            pos += data.get(pos..end)?.iter().position(|&b| b == 0)? + 1;
        }
    }
    if flags & FHCRC != 0 {
        pos += 2;
    }
    data.get(pos..end)
}

#[cfg(feature = "compression")]
fn crc32(data: &[u8]) -> u32 {
    const fn table() -> [u32; 256] {
        let mut t = [0u32; 256];
        let mut i = 0;
        while i < 256 {
            let mut c = i as u32;
            let mut k = 0;
            while k < 8 {
                c = if c & 1 != 0 {
                    0xEDB8_8320 ^ (c >> 1)
                } else {
                    c >> 1
                };
                k += 1;
            }
            t[i] = c;
            i += 1;
        }
        t
    }
    const TABLE: [u32; 256] = table();
    !data.iter().fold(!0u32, |c, &b| {
        TABLE[((c ^ b as u32) & 0xFF) as usize] ^ (c >> 8)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::status::Code;

    fn reader(max: usize, c: Compression) -> MessageReader {
        MessageReader::new(max, c, Direction::Request)
    }

    #[test]
    fn framing_split_anywhere() {
        let mut wire = encode(b"hello", Compression::Identity);
        wire.extend(encode(b"", Compression::Identity));
        wire.extend(encode(&[7; 300], Compression::Identity));
        for split in 0..wire.len() {
            let mut r = reader(1000, Compression::Identity);
            let mut got = Vec::new();
            r.push(&wire[..split]);
            while let Some(m) = r.next() {
                got.push(m.unwrap());
            }
            r.push(&wire[split..]);
            while let Some(m) = r.next() {
                got.push(m.unwrap());
            }
            assert_eq!(got, [b"hello".to_vec(), Vec::new(), alloc::vec![7; 300]]);
            assert!(!r.has_partial());
        }
    }

    #[test]
    fn errors_match_tonic() {
        let mut r = reader(10, Compression::Identity);
        r.push(&[0, 0, 0, 0, 11]);
        let e = r.next().unwrap().unwrap_err();
        assert_eq!(e.code, Code::OutOfRange);
        assert_eq!(
            e.message,
            "Error, decoded message length too large: found 11 bytes, the limit is: 10 bytes"
        );

        let mut r = reader(10, Compression::Identity);
        r.push(&[1, 0, 0, 0, 1, 0]);
        let e = r.next().unwrap().unwrap_err();
        assert_eq!(e.code, Code::Internal);
        assert!(e.message.contains("compressed-flag but no grpc-encoding"));

        let mut r = MessageReader::new(10, Compression::Identity, Direction::Response);
        r.push(&[2, 0, 0, 0, 0]);
        let e = r.next().unwrap().unwrap_err();
        assert_eq!(
            e.message,
            "protocol error: received message with invalid compression flag: 2 (valid flags are 0 and 1) while receiving response with status: 200 OK"
        );
    }

    #[test]
    fn negotiation() {
        let all = [Compression::Gzip, Compression::Deflate];
        assert_eq!(accept_header(&[]), None);
        assert_eq!(pick(&[], b"gzip"), Compression::Identity);
        let on = cfg!(feature = "compression");
        assert_eq!(
            accept_header(&all),
            on.then(|| b"gzip,deflate,identity".to_vec())
        );
        let want = if on {
            Compression::Deflate
        } else {
            Compression::Identity
        };
        assert_eq!(pick(&all, b"identity, deflate, gzip"), want);
        let (status, accept) = received_encoding(&[], Some(b"gzip")).unwrap_err();
        assert_eq!(status.code, Code::Unimplemented);
        assert_eq!(
            status.message,
            "Content is compressed with `gzip` which isn't supported"
        );
        assert_eq!(accept, b"identity");
        assert_eq!(
            received_encoding(&[], Some(b"identity")).unwrap(),
            Compression::Identity
        );
    }

    #[cfg(feature = "compression")]
    #[test]
    fn compression_round_trip() {
        let data: Vec<u8> = (0..5000u32).map(|i| (i % 251) as u8).collect();
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        for c in [Compression::Gzip, Compression::Deflate] {
            let wire = encode(&data, c);
            assert_eq!(wire[0], 1);
            assert!(wire.len() < data.len());
            let mut r = reader(10_000, c);
            r.push(&wire);
            assert_eq!(r.next().unwrap().unwrap(), data);
            // Decompressed size above the limit.
            let mut r = reader(4000, c);
            r.push(&wire);
            assert_eq!(r.next().unwrap().unwrap_err().code, Code::OutOfRange);
            // Corrupted body.
            let mut bad = wire.clone();
            let n = bad.len();
            bad[n - 3] ^= 0xFF;
            let mut r = reader(10_000, c);
            r.push(&bad);
            let e = r.next().unwrap().unwrap_err();
            assert_eq!(e.code, Code::Internal);
            assert!(e.message.starts_with("Error decompressing: "));
        }
    }
}
