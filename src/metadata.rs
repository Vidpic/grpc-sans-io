//! Custom metadata (gRPC headers and trailers) and `grpc-timeout`.

use alloc::string::String;
use alloc::vec::Vec;
use core::time::Duration;

/// One metadata value: ASCII, or binary for keys ending in `-bin` (sent
/// base64-encoded).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetadataValue {
    /// A printable ASCII value.
    Ascii(String),
    /// A binary value, under a key ending in `-bin`.
    Binary(Vec<u8>),
}

/// Error adding a metadata entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetadataError {
    /// The key is empty, not lowercase `[0-9a-z_.-]`, or reserved (starts
    /// with `:` or `grpc-`, or is a connection header).
    InvalidKey,
    /// An ASCII value with characters outside 0x20..=0x7E, or a binary
    /// value under a key without `-bin` (or the other way round).
    InvalidValue,
}

/// Custom metadata of a call: ordered key/value pairs, keys may repeat.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Metadata {
    entries: Vec<(String, MetadataValue)>,
}

impl Metadata {
    /// No entries.
    pub fn new() -> Self {
        Self::default()
    }

    /// True if there are no entries.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The number of entries; a repeated key counts each time.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Adds an ASCII entry: printable ASCII and spaces, but no leading or
    /// trailing space (HTTP/2 rejects such a field value, RFC 9113 8.2.1).
    ///
    /// # Errors
    ///
    /// [`MetadataError::InvalidKey`] for an empty, invalid or reserved
    /// key, [`MetadataError::InvalidValue`] for a key ending in `-bin` or
    /// a value outside these rules.
    pub fn insert(&mut self, key: &str, value: &str) -> Result<(), MetadataError> {
        check_key(key)?;
        if key.ends_with("-bin")
            || !value.bytes().all(|b| (0x20..=0x7E).contains(&b))
            || value.starts_with(' ')
            || value.ends_with(' ')
        {
            return Err(MetadataError::InvalidValue);
        }
        self.entries
            .push((String::from(key), MetadataValue::Ascii(String::from(value))));
        Ok(())
    }

    /// Adds a binary entry; `key` must end in `-bin`.
    ///
    /// # Errors
    ///
    /// [`MetadataError::InvalidKey`] for an empty, invalid or reserved
    /// key, [`MetadataError::InvalidValue`] for a key without `-bin`.
    pub fn insert_bin(&mut self, key: &str, value: &[u8]) -> Result<(), MetadataError> {
        check_key(key)?;
        if !key.ends_with("-bin") {
            return Err(MetadataError::InvalidValue);
        }
        self.entries
            .push((String::from(key), MetadataValue::Binary(value.to_vec())));
        Ok(())
    }

    /// The first value under `key`.
    pub fn get(&self, key: &str) -> Option<&MetadataValue> {
        self.entries.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    /// The first ASCII value under `key`.
    pub fn get_str(&self, key: &str) -> Option<&str> {
        match self.get(key)? {
            MetadataValue::Ascii(s) => Some(s),
            MetadataValue::Binary(_) => None,
        }
    }

    /// The first binary value under `key`.
    pub fn get_bin(&self, key: &str) -> Option<&[u8]> {
        match self.get(key)? {
            MetadataValue::Binary(b) => Some(b),
            MetadataValue::Ascii(_) => None,
        }
    }

    /// All values under `key`, in order.
    pub fn get_all<'a>(&'a self, key: &'a str) -> impl Iterator<Item = &'a MetadataValue> + 'a {
        self.entries
            .iter()
            .filter(move |(k, _)| k == key)
            .map(|(_, v)| v)
    }

    /// All entries, in order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &MetadataValue)> {
        self.entries.iter().map(|(k, v)| (k.as_str(), v))
    }

    /// Takes a received header field. Reserved and invalid fields are
    /// skipped, as are `-bin` values that are not valid base64.
    pub(crate) fn push_received(&mut self, name: &[u8], value: &[u8]) {
        let Ok(key) = core::str::from_utf8(name) else {
            return;
        };
        if check_key(key).is_err() {
            return;
        }
        let value = if key.ends_with("-bin") {
            match base64_decode(value) {
                Some(v) => MetadataValue::Binary(v),
                None => return,
            }
        } else {
            match core::str::from_utf8(value) {
                Ok(s) => MetadataValue::Ascii(String::from(s)),
                Err(_) => return,
            }
        };
        self.entries.push((String::from(key), value));
    }

    /// Encodes the entries into an HPACK block.
    pub(crate) fn encode(&self, block: &mut Vec<u8>) {
        for (key, value) in &self.entries {
            match value {
                MetadataValue::Ascii(s) => {
                    crate::hpack::encode_literal(block, key.as_bytes(), s.as_bytes())
                }
                MetadataValue::Binary(b) => {
                    crate::hpack::encode_literal(block, key.as_bytes(), &base64_encode(b))
                }
            }
        }
    }
}

/// Header names this crate sets or interprets itself.
fn reserved(key: &str) -> bool {
    key.starts_with("grpc-")
        || matches!(
            key,
            "content-type"
                | "te"
                | "connection"
                | "keep-alive"
                | "proxy-connection"
                | "transfer-encoding"
                | "upgrade"
                | "host"
        )
}

fn check_key(key: &str) -> Result<(), MetadataError> {
    let valid = !key.is_empty()
        && key
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'z' | b'_' | b'.' | b'-'));
    if !valid || reserved(key) {
        return Err(MetadataError::InvalidKey);
    }
    Ok(())
}

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Base64 without padding, as tonic sends `-bin` values.
pub(crate) fn base64_encode(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            chunk.get(1).copied().unwrap_or(0),
            chunk.get(2).copied().unwrap_or(0),
        ];
        let n = (b[0] as u32) << 16 | (b[1] as u32) << 8 | b[2] as u32;
        for i in 0..=chunk.len() {
            out.push(B64[(n >> (18 - 6 * i) & 0x3F) as usize]);
        }
    }
    out
}

/// Base64, padded or not (receivers must accept both).
pub(crate) fn base64_decode(data: &[u8]) -> Option<Vec<u8>> {
    let data = match data.iter().position(|&b| b == b'=') {
        Some(p) if data[p..].iter().all(|&b| b == b'=') && data[p..].len() <= 2 => &data[..p],
        Some(_) => return None,
        None => data,
    };
    if data.len() % 4 == 1 {
        return None;
    }
    let mut out = Vec::with_capacity(data.len() * 3 / 4);
    let mut acc = 0u32;
    let mut bits = 0;
    for &c in data {
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        acc = acc << 6 | v as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
    }
    Some(out)
}

/// Parses a `grpc-timeout` value: up to 8 digits and a unit (H, M, S, m,
/// u, n).
pub(crate) fn parse_timeout(value: &[u8]) -> Option<Duration> {
    let (&unit, digits) = value.split_last()?;
    if digits.is_empty() || digits.len() > 8 || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let n = digits
        .iter()
        .fold(0u64, |acc, &d| acc * 10 + (d - b'0') as u64);
    Some(match unit {
        b'H' => Duration::from_secs(n * 3600),
        b'M' => Duration::from_secs(n * 60),
        b'S' => Duration::from_secs(n),
        b'm' => Duration::from_millis(n),
        b'u' => Duration::from_micros(n),
        b'n' => Duration::from_nanos(n),
        _ => return None,
    })
}

/// Encodes a timeout as `grpc-timeout`, in the finest unit that fits into
/// 8 digits (rounded up, so the deadline is never shorter).
pub(crate) fn encode_timeout(timeout: Duration) -> Vec<u8> {
    const MAX: u128 = 99_999_999;
    let nanos = timeout.as_nanos();
    let units: [(u128, u8); 6] = [
        (1, b'n'),
        (1_000, b'u'),
        (1_000_000, b'm'),
        (1_000_000_000, b'S'),
        (60_000_000_000, b'M'),
        (3_600_000_000_000, b'H'),
    ];
    for (scale, unit) in units {
        let n = nanos.div_ceil(scale);
        if n <= MAX {
            let mut out = alloc::format!("{n}").into_bytes();
            out.push(unit);
            return out;
        }
    }
    b"99999999H".to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_round_trip() {
        for len in 0..10 {
            let data: Vec<u8> = (0..len).map(|i| (i * 37 + 200) as u8).collect();
            let enc = base64_encode(&data);
            assert_eq!(base64_decode(&enc).unwrap(), data);
            let mut padded = enc.clone();
            while padded.len() % 4 != 0 {
                padded.push(b'=');
            }
            assert_eq!(base64_decode(&padded).unwrap(), data);
        }
        assert_eq!(base64_encode(b"foobar"), b"Zm9vYmFy");
        assert_eq!(base64_encode(b"fo"), b"Zm8");
        assert_eq!(base64_decode(b"Zm8=").unwrap(), b"fo");
        assert!(base64_decode(b"Zm9v!").is_none());
        assert!(base64_decode(b"Z===").is_none());
    }

    #[test]
    fn timeouts() {
        assert_eq!(parse_timeout(b"100m"), Some(Duration::from_millis(100)));
        assert_eq!(parse_timeout(b"2H"), Some(Duration::from_secs(7200)));
        assert_eq!(parse_timeout(b"123456789S"), None);
        assert_eq!(parse_timeout(b"S"), None);
        assert_eq!(parse_timeout(b"5x"), None);
        assert_eq!(encode_timeout(Duration::from_millis(1500)), b"1500000u");
        assert_eq!(encode_timeout(Duration::from_secs(1000)), b"1000000m");
        for d in [
            Duration::from_nanos(7),
            Duration::from_secs(5),
            Duration::from_secs(86_400 * 365),
        ] {
            assert!(parse_timeout(&encode_timeout(d)).unwrap() >= d);
        }
    }

    #[test]
    fn keys_are_checked() {
        let mut m = Metadata::new();
        assert!(m.insert("x-user", "alice").is_ok());
        assert_eq!(m.insert("X-User", "a"), Err(MetadataError::InvalidKey));
        assert_eq!(m.insert("grpc-status", "0"), Err(MetadataError::InvalidKey));
        assert_eq!(m.insert("x-bin", "a"), Err(MetadataError::InvalidValue));
        assert_eq!(m.insert("x", "a\n"), Err(MetadataError::InvalidValue));
        assert!(m.insert_bin("x-bin", &[0, 255]).is_ok());
        assert_eq!(m.get_bin("x-bin"), Some(&[0u8, 255][..]));
        assert_eq!(m.get_str("x-user"), Some("alice"));
    }
}
