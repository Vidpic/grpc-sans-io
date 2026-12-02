//! HPACK (RFC 7541): a full decoder (static and dynamic table, Huffman) and
//! a minimal encoder that only emits literals without indexing, so it never
//! needs a dynamic table of its own.

use crate::huffman_table::{CODES, LENGTHS};
use alloc::collections::VecDeque;
use alloc::vec::Vec;

/// HPACK decoding errors. All of them are connection errors
/// (`COMPRESSION_ERROR`) in HTTP/2.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HpackError {
    /// The block ended in the middle of a representation.
    Truncated,
    /// An integer does not fit into 32 bits.
    IntegerOverflow,
    /// Index 0 or an index past the end of the tables.
    InvalidIndex,
    /// Invalid Huffman code, padding or an encoded EOS.
    InvalidHuffman,
    /// A table size update above the negotiated maximum, or one after the
    /// first field of a block (RFC 7541, 4.2).
    InvalidTableSize,
}

/// The static table (RFC 7541, Appendix A); index 1 is the first entry.
const STATIC_TABLE: [(&str, &str); 61] = [
    (":authority", ""),
    (":method", "GET"),
    (":method", "POST"),
    (":path", "/"),
    (":path", "/index.html"),
    (":scheme", "http"),
    (":scheme", "https"),
    (":status", "200"),
    (":status", "204"),
    (":status", "206"),
    (":status", "304"),
    (":status", "400"),
    (":status", "404"),
    (":status", "500"),
    ("accept-charset", ""),
    ("accept-encoding", "gzip, deflate"),
    ("accept-language", ""),
    ("accept-ranges", ""),
    ("accept", ""),
    ("access-control-allow-origin", ""),
    ("age", ""),
    ("allow", ""),
    ("authorization", ""),
    ("cache-control", ""),
    ("content-disposition", ""),
    ("content-encoding", ""),
    ("content-language", ""),
    ("content-length", ""),
    ("content-location", ""),
    ("content-range", ""),
    ("content-type", ""),
    ("cookie", ""),
    ("date", ""),
    ("etag", ""),
    ("expect", ""),
    ("expires", ""),
    ("from", ""),
    ("host", ""),
    ("if-match", ""),
    ("if-modified-since", ""),
    ("if-none-match", ""),
    ("if-range", ""),
    ("if-unmodified-since", ""),
    ("last-modified", ""),
    ("link", ""),
    ("location", ""),
    ("max-forwards", ""),
    ("proxy-authenticate", ""),
    ("proxy-authorization", ""),
    ("range", ""),
    ("referer", ""),
    ("refresh", ""),
    ("retry-after", ""),
    ("server", ""),
    ("set-cookie", ""),
    ("strict-transport-security", ""),
    ("transfer-encoding", ""),
    ("user-agent", ""),
    ("vary", ""),
    ("via", ""),
    ("www-authenticate", ""),
];

/// `SETTINGS_HEADER_TABLE_SIZE` default.
pub const DEFAULT_TABLE_SIZE: usize = 4096;

/// Static table index of the `:authority` name.
pub const AUTHORITY: usize = 1;
/// Static table index of `:method: POST`.
pub const METHOD_POST: usize = 3;
/// Static table index of the `:path` name (with value `/`).
pub const PATH: usize = 4;
/// Static table index of `:scheme: http`.
pub const SCHEME_HTTP: usize = 6;
/// Static table index of `:scheme: https`.
pub const SCHEME_HTTPS: usize = 7;
/// Static table index of the `user-agent` name.
pub const USER_AGENT: usize = 58;
/// Static table index of the `:status` name (with value 200).
pub const STATUS: usize = 8;
/// Static table index of `:status: 200`.
pub const STATUS_200: usize = 8;
/// Static table index of the `content-type` name.
pub const CONTENT_TYPE: usize = 31;

/// Octets grouped by code length, ascending, with the start of each group.
struct HuffmanGroups {
    symbols: [u8; 256],
    /// `start[len]..start[len + 1]` are the symbols with a code of `len` bits.
    start: [u16; 32],
}

const fn huffman_groups() -> HuffmanGroups {
    let mut symbols = [0u8; 256];
    let mut start = [0u16; 32];
    let mut n = 0usize;
    let mut len = 0usize;
    while len < 31 {
        start[len] = n as u16;
        let mut sym = 0usize;
        while sym < 256 {
            if LENGTHS[sym] as usize == len {
                symbols[n] = sym as u8;
                n += 1;
            }
            sym += 1;
        }
        len += 1;
    }
    start[31] = n as u16;
    HuffmanGroups { symbols, start }
}

const GROUPS: HuffmanGroups = huffman_groups();

/// Decodes a Huffman-coded string, appending the octets to `dst`.
///
/// # Errors
///
/// [`HpackError::InvalidHuffman`] for an invalid code, invalid padding or
/// an encoded EOS.
pub fn huffman_decode(src: &[u8], dst: &mut Vec<u8>) -> Result<(), HpackError> {
    let mut code: u32 = 0;
    let mut len: usize = 0;
    for &byte in src {
        for bit in (0..8).rev() {
            code = (code << 1) | ((byte >> bit) & 1) as u32;
            len += 1;
            if len > 30 {
                return Err(HpackError::InvalidHuffman);
            }
            let group = GROUPS.start[len] as usize..GROUPS.start[len + 1] as usize;
            if let Some(&sym) = GROUPS.symbols[group]
                .iter()
                .find(|&&s| CODES[s as usize] == code)
            {
                dst.push(sym);
                code = 0;
                len = 0;
            }
        }
    }
    // Padding: fewer than 8 bits, all ones (a prefix of EOS).
    if len > 7 || code != (1 << len) - 1 {
        return Err(HpackError::InvalidHuffman);
    }
    Ok(())
}

/// Reads an integer with an `n`-bit prefix (RFC 7541, 5.1) starting at
/// `src[*pos]`, and advances `pos`.
fn decode_int(src: &[u8], pos: &mut usize, n: u8) -> Result<usize, HpackError> {
    let mask = (1u32 << n) - 1;
    let first = *src.get(*pos).ok_or(HpackError::Truncated)?;
    *pos += 1;
    let mut value = (first as u32 & mask) as u64;
    if value < mask as u64 {
        return Ok(value as usize);
    }
    let mut shift = 0u32;
    loop {
        let b = *src.get(*pos).ok_or(HpackError::Truncated)?;
        *pos += 1;
        if shift > 28 {
            return Err(HpackError::IntegerOverflow);
        }
        value += ((b & 0x7F) as u64) << shift;
        if value > u32::MAX as u64 {
            return Err(HpackError::IntegerOverflow);
        }
        shift += 7;
        if b & 0x80 == 0 {
            return Ok(value as usize);
        }
    }
}

/// Reads a string literal (RFC 7541, 5.2).
fn decode_string(src: &[u8], pos: &mut usize) -> Result<Vec<u8>, HpackError> {
    let huffman = *src.get(*pos).ok_or(HpackError::Truncated)? & 0x80 != 0;
    let len = decode_int(src, pos, 7)?;
    let end = pos.checked_add(len).ok_or(HpackError::Truncated)?;
    let raw = src.get(*pos..end).ok_or(HpackError::Truncated)?;
    *pos = end;
    if huffman {
        let mut out = Vec::with_capacity(len * 8 / 5);
        huffman_decode(raw, &mut out)?;
        Ok(out)
    } else {
        Ok(raw.to_vec())
    }
}

/// Per-entry overhead in the table size accounting (RFC 7541, 4.1).
const ENTRY_OVERHEAD: usize = 32;

/// HPACK decoder state for one connection.
pub struct Decoder {
    /// Dynamic table, newest entry first.
    table: VecDeque<(Vec<u8>, Vec<u8>)>,
    size: usize,
    max_size: usize,
    /// Upper bound for `max_size`: `SETTINGS_HEADER_TABLE_SIZE` we announced.
    limit: usize,
}

impl Decoder {
    /// Creates a decoder whose dynamic table may grow to `limit` bytes.
    pub fn new(limit: usize) -> Self {
        Self {
            table: VecDeque::new(),
            size: 0,
            max_size: limit,
            limit,
        }
    }

    fn evict_to(&mut self, max: usize) {
        while self.size > max {
            let Some((name, value)) = self.table.pop_back() else {
                break;
            };
            self.size -= name.len() + value.len() + ENTRY_OVERHEAD;
        }
    }

    fn insert(&mut self, name: Vec<u8>, value: Vec<u8>) {
        let entry = name.len() + value.len() + ENTRY_OVERHEAD;
        if entry > self.max_size {
            // Too big for the table: it empties the table (RFC 7541, 4.4).
            self.table.clear();
            self.size = 0;
            return;
        }
        self.evict_to(self.max_size - entry);
        self.size += entry;
        self.table.push_front((name, value));
    }

    fn lookup(&self, index: usize) -> Result<(Vec<u8>, Vec<u8>), HpackError> {
        match index {
            0 => Err(HpackError::InvalidIndex),
            1..=61 => {
                let (n, v) = STATIC_TABLE[index - 1];
                Ok((n.as_bytes().to_vec(), v.as_bytes().to_vec()))
            }
            _ => self
                .table
                .get(index - 62)
                .cloned()
                .ok_or(HpackError::InvalidIndex),
        }
    }

    /// Decodes a complete header block, calling `f(name, value)` for each
    /// field in order.
    ///
    /// # Errors
    ///
    /// Any [`HpackError`]; `f` may already have been called for the fields
    /// before the error.
    pub fn decode(
        &mut self,
        block: &[u8],
        mut f: impl FnMut(&[u8], &[u8]),
    ) -> Result<(), HpackError> {
        let mut pos = 0;
        let mut fields_seen = false;
        while pos < block.len() {
            let b = block[pos];
            fields_seen |= b & 0xE0 != 0x20;
            if b & 0x80 != 0 {
                // Indexed header field.
                let index = decode_int(block, &mut pos, 7)?;
                let (name, value) = self.lookup(index)?;
                f(&name, &value);
            } else if b & 0xC0 == 0x40 {
                // Literal with incremental indexing.
                let (name, value) = self.literal(block, &mut pos, 6)?;
                f(&name, &value);
                self.insert(name, value);
            } else if b & 0xE0 == 0x20 {
                // Dynamic table size update.
                let size = decode_int(block, &mut pos, 5)?;
                if size > self.limit || fields_seen {
                    return Err(HpackError::InvalidTableSize);
                }
                self.max_size = size;
                self.evict_to(size);
            } else {
                // Literal without indexing (0000) or never indexed (0001).
                let (name, value) = self.literal(block, &mut pos, 4)?;
                f(&name, &value);
            }
        }
        Ok(())
    }

    fn literal(
        &self,
        block: &[u8],
        pos: &mut usize,
        n: u8,
    ) -> Result<(Vec<u8>, Vec<u8>), HpackError> {
        let index = decode_int(block, pos, n)?;
        let name = if index == 0 {
            decode_string(block, pos)?
        } else {
            self.lookup(index)?.0
        };
        let value = decode_string(block, pos)?;
        Ok((name, value))
    }
}

/// Appends an integer with an `n`-bit prefix; `flags` fills the bits above.
fn encode_int(dst: &mut Vec<u8>, flags: u8, n: u8, mut value: usize) {
    let mask = (1usize << n) - 1;
    if value < mask {
        dst.push(flags | value as u8);
        return;
    }
    dst.push(flags | mask as u8);
    value -= mask;
    while value >= 0x80 {
        dst.push((value as u8 & 0x7F) | 0x80);
        value >>= 7;
    }
    dst.push(value as u8);
}

fn encode_string(dst: &mut Vec<u8>, s: &[u8]) {
    encode_int(dst, 0x00, 7, s.len());
    dst.extend_from_slice(s);
}

/// Appends an indexed header field from the static table.
pub fn encode_indexed(dst: &mut Vec<u8>, index: usize) {
    encode_int(dst, 0x80, 7, index);
}

/// Appends a literal field without indexing, with the name taken from the
/// static table.
pub fn encode_literal_indexed_name(dst: &mut Vec<u8>, name_index: usize, value: &[u8]) {
    encode_int(dst, 0x00, 4, name_index);
    encode_string(dst, value);
}

/// Appends a literal field without indexing, with a literal name.
pub fn encode_literal(dst: &mut Vec<u8>, name: &[u8], value: &[u8]) {
    dst.push(0x00);
    encode_string(dst, name);
    encode_string(dst, value);
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::string::String;

    fn hex(s: &str) -> Vec<u8> {
        let s: String = s.chars().filter(|c| !c.is_whitespace()).collect();
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    fn decode_all(d: &mut Decoder, block: &[u8]) -> Vec<(String, String)> {
        let mut out = Vec::new();
        d.decode(block, |n, v| {
            out.push((
                String::from_utf8(n.to_vec()).unwrap(),
                String::from_utf8(v.to_vec()).unwrap(),
            ))
        })
        .unwrap();
        out
    }

    fn pairs(p: &[(&str, &str)]) -> Vec<(String, String)> {
        p.iter()
            .map(|(n, v)| (String::from(*n), String::from(*v)))
            .collect()
    }

    #[test]
    fn huffman_rfc_example() {
        // RFC 7541, C.4.1
        let mut out = Vec::new();
        huffman_decode(&hex("f1e3 c2e5 f23a 6ba0 ab90 f4ff"), &mut out).unwrap();
        assert_eq!(out, b"www.example.com");
    }

    #[test]
    fn huffman_every_octet() {
        // Encode all octets with the table and decode them again.
        let mut bits: Vec<bool> = Vec::new();
        for sym in 0..256usize {
            for i in (0..LENGTHS[sym]).rev() {
                bits.push((CODES[sym] >> i) & 1 == 1);
            }
        }
        while bits.len() % 8 != 0 {
            bits.push(true);
        }
        let bytes: Vec<u8> = bits
            .chunks(8)
            .map(|c| c.iter().fold(0u8, |a, &b| (a << 1) | b as u8))
            .collect();
        let mut out = Vec::new();
        huffman_decode(&bytes, &mut out).unwrap();
        assert_eq!(out, (0..=255u8).collect::<Vec<_>>());
    }

    #[test]
    fn huffman_rejects_bad_padding() {
        // 'a' is 00011 (5 bits); padding with zeros is invalid.
        let mut out = Vec::new();
        assert_eq!(
            huffman_decode(&[0b0001_1000], &mut out),
            Err(HpackError::InvalidHuffman)
        );
    }

    #[test]
    fn rfc_requests_with_huffman() {
        // RFC 7541, C.4.1 - C.4.3: three requests sharing one dynamic table.
        let mut d = Decoder::new(4096);
        assert_eq!(
            decode_all(&mut d, &hex("8286 8441 8cf1 e3c2 e5f2 3a6b a0ab 90f4 ff")),
            pairs(&[
                (":method", "GET"),
                (":scheme", "http"),
                (":path", "/"),
                (":authority", "www.example.com")
            ])
        );
        assert_eq!(
            decode_all(&mut d, &hex("8286 84be 5886 a8eb 1064 9cbf")),
            pairs(&[
                (":method", "GET"),
                (":scheme", "http"),
                (":path", "/"),
                (":authority", "www.example.com"),
                ("cache-control", "no-cache"),
            ])
        );
        assert_eq!(
            decode_all(
                &mut d,
                &hex("8287 85bf 4088 25a8 49e9 5ba9 7d7f 8925 a849 e95b b8e8 b4bf")
            ),
            pairs(&[
                (":method", "GET"),
                (":scheme", "https"),
                (":path", "/index.html"),
                (":authority", "www.example.com"),
                ("custom-key", "custom-value"),
            ])
        );
        assert_eq!(d.size, 164);
    }

    #[test]
    fn integers_round_trip() {
        for n in [4u8, 5, 6, 7] {
            for v in [
                0usize, 1, 14, 15, 30, 31, 62, 63, 126, 127, 128, 1337, 70_000,
            ] {
                let mut buf = Vec::new();
                encode_int(&mut buf, 0, n, v);
                let mut pos = 0;
                assert_eq!(decode_int(&buf, &mut pos, n).unwrap(), v);
                assert_eq!(pos, buf.len());
            }
        }
    }

    #[test]
    fn encoder_output_decodes() {
        let mut block = Vec::new();
        encode_indexed(&mut block, STATUS_200);
        encode_literal_indexed_name(&mut block, CONTENT_TYPE, b"application/grpc");
        encode_literal(&mut block, b"grpc-status", b"0");
        let mut d = Decoder::new(4096);
        assert_eq!(
            decode_all(&mut d, &block),
            pairs(&[
                (":status", "200"),
                ("content-type", "application/grpc"),
                ("grpc-status", "0")
            ])
        );
    }
}
