//! Header block validation (RFC 9113, 8.2 and 8.3).

use alloc::vec::Vec;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum BlockKind {
    Request,
    Response,
    Trailers,
}

pub(super) struct BlockInfo {
    pub informational: bool,
    pub content_length: Option<u64>,
}

/// Checks a header block against RFC 9113, 8.2 and 8.3. Err means the
/// message is malformed (a stream error of type `PROTOCOL_ERROR`).
pub(super) fn validate(fields: &[(Vec<u8>, Vec<u8>)], kind: BlockKind) -> Result<BlockInfo, ()> {
    let mut regular_seen = false;
    let mut seen = [false; 5]; // :method :scheme :path :authority :status
    let mut method_connect = false;
    let mut path_empty = false;
    let mut status: Option<&[u8]> = None;
    let mut content_length = None;
    for (name, value) in fields {
        if name.is_empty() {
            return Err(());
        }
        // Field values: no NUL, CR, LF; no leading or trailing whitespace.
        if value.iter().any(|&b| b == 0 || b == b'\r' || b == b'\n')
            || value.first().is_some_and(|&b| b == b' ' || b == b'\t')
            || value.last().is_some_and(|&b| b == b' ' || b == b'\t')
        {
            return Err(());
        }
        if name[0] == b':' {
            if regular_seen || kind == BlockKind::Trailers {
                return Err(());
            }
            let i = match (name.as_slice(), kind) {
                (b":method", BlockKind::Request) => 0,
                (b":scheme", BlockKind::Request) => 1,
                (b":path", BlockKind::Request) => 2,
                (b":authority", BlockKind::Request) => 3,
                (b":status", BlockKind::Response) => 4,
                _ => return Err(()),
            };
            if seen[i] {
                return Err(());
            }
            seen[i] = true;
            match i {
                0 => method_connect = value == b"CONNECT",
                2 => path_empty = value.is_empty(),
                4 => status = Some(value),
                _ => {}
            }
            continue;
        }
        regular_seen = true;
        if name
            .iter()
            .any(|&b| b.is_ascii_uppercase() || b <= 0x20 || b == 0x7F || b >= 0x80)
        {
            return Err(());
        }
        match name.as_slice() {
            b"connection" | b"keep-alive" | b"proxy-connection" | b"transfer-encoding"
            | b"upgrade" => return Err(()),
            b"te" if value != b"trailers" => return Err(()),
            b"content-length" => {
                let s = core::str::from_utf8(value).map_err(|_| ())?;
                let n: u64 = s.parse().map_err(|_| ())?;
                if content_length.is_some_and(|c| c != n) {
                    return Err(());
                }
                content_length = Some(n);
            }
            _ => {}
        }
    }
    let mut informational = false;
    match kind {
        BlockKind::Request => {
            if !seen[0] {
                return Err(());
            }
            if method_connect {
                if seen[1] || seen[2] || !seen[3] {
                    return Err(());
                }
            } else if !seen[1] || !seen[2] || path_empty {
                return Err(());
            }
        }
        BlockKind::Response => {
            let s = status.ok_or(())?;
            if s.len() != 3 || !s.iter().all(u8::is_ascii_digit) {
                return Err(());
            }
            informational = s[0] == b'1';
        }
        BlockKind::Trailers => {}
    }
    Ok(BlockInfo {
        informational,
        content_length,
    })
}
