//! gRPC status codes and the status of a finished call.

use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;

/// gRPC status codes (`grpc/doc/statuscodes.md`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u32)]
pub enum Code {
    /// `OK`: not an error; the call succeeded.
    Ok = 0,
    /// `CANCELLED`: the call was cancelled, usually by the caller.
    Cancelled = 1,
    /// `UNKNOWN`: an unknown error, e.g. a status from another error space.
    Unknown = 2,
    /// `INVALID_ARGUMENT`: the client sent an invalid argument.
    InvalidArgument = 3,
    /// `DEADLINE_EXCEEDED`: the deadline passed before the call completed.
    DeadlineExceeded = 4,
    /// `NOT_FOUND`: a requested entity was not found.
    NotFound = 5,
    /// `ALREADY_EXISTS`: the entity the client tried to create already exists.
    AlreadyExists = 6,
    /// `PERMISSION_DENIED`: the caller may not run the call.
    PermissionDenied = 7,
    /// `RESOURCE_EXHAUSTED`: a resource ran out, e.g. a quota or a message size limit.
    ResourceExhausted = 8,
    /// `FAILED_PRECONDITION`: the system is not in the state the call needs.
    FailedPrecondition = 9,
    /// `ABORTED`: the call was aborted, usually by a concurrency conflict.
    Aborted = 10,
    /// `OUT_OF_RANGE`: the call went past the valid range.
    OutOfRange = 11,
    /// `UNIMPLEMENTED`: the method is not implemented or not supported.
    Unimplemented = 12,
    /// `INTERNAL`: an internal error.
    Internal = 13,
    /// `UNAVAILABLE`: the service is unavailable for now; retrying may help.
    Unavailable = 14,
    /// `DATA_LOSS`: unrecoverable data loss or corruption.
    DataLoss = 15,
    /// `UNAUTHENTICATED`: the call lacks valid credentials.
    Unauthenticated = 16,
}

impl Code {
    /// The code for a numeric value; values outside 0..=16 are `Unknown`, as
    /// the gRPC specification requires of receivers.
    pub fn from_u32(value: u32) -> Self {
        use Code::*;
        const ALL: [Code; 17] = [
            Ok,
            Cancelled,
            Unknown,
            InvalidArgument,
            DeadlineExceeded,
            NotFound,
            AlreadyExists,
            PermissionDenied,
            ResourceExhausted,
            FailedPrecondition,
            Aborted,
            OutOfRange,
            Unimplemented,
            Internal,
            Unavailable,
            DataLoss,
            Unauthenticated,
        ];
        ALL.get(value as usize).copied().unwrap_or(Unknown)
    }

    /// The numeric value sent in `grpc-status`.
    pub fn as_u32(self) -> u32 {
        self as u32
    }

    /// The code a client reports for a non-200 HTTP status without
    /// `grpc-status` (`grpc/doc/http-grpc-status-mapping.md`).
    pub fn from_http_status(status: u16) -> Self {
        match status {
            400 => Code::Internal,
            401 => Code::Unauthenticated,
            403 => Code::PermissionDenied,
            404 => Code::Unimplemented,
            429 | 502 | 503 | 504 => Code::Unavailable,
            _ => Code::Unknown,
        }
    }
}

impl From<u32> for Code {
    fn from(value: u32) -> Self {
        Self::from_u32(value)
    }
}

impl From<Code> for u32 {
    fn from(code: Code) -> Self {
        code as u32
    }
}

/// The outcome of a call: a code, an optional message and optional binary
/// details (`grpc-status-details-bin`, e.g. an encoded `google.rpc.Status`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    /// The status code (`grpc-status`).
    pub code: Code,
    /// A message for developers, sent percent-encoded as `grpc-message`;
    /// may be empty.
    pub message: String,
    /// Binary details (`grpc-status-details-bin`); empty when there are
    /// none.
    pub details: Vec<u8>,
}

macro_rules! constructors {
    ($($(#[$doc:meta])* $name:ident => $code:ident,)*) => {
        $(
            $(#[$doc])*
            pub fn $name(message: impl Into<String>) -> Self {
                Self::new(Code::$code, message)
            }
        )*
    };
}

impl Status {
    /// A status with `code` and `message`, without details.
    pub fn new(code: Code, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            details: Vec::new(),
        }
    }

    /// A status with binary details, sent as `grpc-status-details-bin`.
    pub fn with_details(code: Code, message: impl Into<String>, details: Vec<u8>) -> Self {
        Self {
            code,
            message: message.into(),
            details,
        }
    }

    /// Status `OK` without message.
    pub fn ok() -> Self {
        Self::new(Code::Ok, String::new())
    }

    /// True if the code is `OK`.
    pub fn is_ok(&self) -> bool {
        self.code == Code::Ok
    }

    /// `CANCELLED` "Timeout expired": what tonic answers when a call's
    /// deadline passes (see [`crate::Server::handle_timeout`]).
    pub fn timeout_expired() -> Self {
        Self::new(Code::Cancelled, "Timeout expired")
    }

    constructors! {
        /// Status `CANCELLED` with `message`.
        cancelled => Cancelled,
        /// Status `UNKNOWN` with `message`.
        unknown => Unknown,
        /// Status `INVALID_ARGUMENT` with `message`.
        invalid_argument => InvalidArgument,
        /// Status `DEADLINE_EXCEEDED` with `message`.
        deadline_exceeded => DeadlineExceeded,
        /// Status `NOT_FOUND` with `message`.
        not_found => NotFound,
        /// Status `ALREADY_EXISTS` with `message`.
        already_exists => AlreadyExists,
        /// Status `PERMISSION_DENIED` with `message`.
        permission_denied => PermissionDenied,
        /// Status `RESOURCE_EXHAUSTED` with `message`.
        resource_exhausted => ResourceExhausted,
        /// Status `FAILED_PRECONDITION` with `message`.
        failed_precondition => FailedPrecondition,
        /// Status `ABORTED` with `message`.
        aborted => Aborted,
        /// Status `OUT_OF_RANGE` with `message`.
        out_of_range => OutOfRange,
        /// Status `UNIMPLEMENTED` with `message`.
        unimplemented => Unimplemented,
        /// Status `INTERNAL` with `message`.
        internal => Internal,
        /// Status `UNAVAILABLE` with `message`.
        unavailable => Unavailable,
        /// Status `DATA_LOSS` with `message`.
        data_loss => DataLoss,
        /// Status `UNAUTHENTICATED` with `message`.
        unauthenticated => Unauthenticated,
    }
}

impl fmt::Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self.code)?;
        if !self.message.is_empty() {
            write!(f, ": {}", self.message)?;
        }
        Ok(())
    }
}

/// Percent-encodes a `grpc-message` value with the character set tonic
/// uses: controls, non-ASCII and the characters in `` "#%<>`?{}``.
pub(crate) fn percent_encode(message: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(message.len());
    for &b in message.as_bytes() {
        let escape = !(0x20..0x7F).contains(&b)
            || matches!(
                b,
                b' ' | b'"' | b'#' | b'%' | b'<' | b'>' | b'`' | b'?' | b'{' | b'}'
            );
        if escape {
            const HEX: &[u8; 16] = b"0123456789ABCDEF";
            out.extend_from_slice(&[b'%', HEX[(b >> 4) as usize], HEX[(b & 0xF) as usize]]);
        } else {
            out.push(b);
        }
    }
    out
}

/// Decodes a `grpc-message` value. Malformed escapes are kept as they are;
/// invalid UTF-8 is an error, as in tonic.
pub(crate) fn percent_decode(value: &[u8]) -> Result<String, core::str::Utf8Error> {
    fn hex(b: u8) -> Option<u8> {
        match b {
            b'0'..=b'9' => Some(b - b'0'),
            b'a'..=b'f' => Some(b - b'a' + 10),
            b'A'..=b'F' => Some(b - b'A' + 10),
            _ => None,
        }
    }
    let mut out = Vec::with_capacity(value.len());
    let mut i = 0;
    while i < value.len() {
        if value[i] == b'%' {
            let h = value.get(i + 1).copied().and_then(hex);
            let l = value.get(i + 2).copied().and_then(hex);
            if let (Some(h), Some(l)) = (h, l) {
                out.push(h << 4 | l);
                i += 3;
                continue;
            }
        }
        out.push(value[i]);
        i += 1;
    }
    core::str::from_utf8(&out).map(String::from)
}

/// Parses a `grpc-status` value; anything that is not a number is
/// `UNKNOWN`, as in tonic.
pub(crate) fn parse_code(value: &[u8]) -> Code {
    core::str::from_utf8(value)
        .ok()
        .and_then(|s| s.parse::<u32>().ok())
        .map_or(Code::Unknown, Code::from_u32)
}

/// The gRPC status for a stream reset with HTTP/2 error `code`, with the
/// code mapping and wording of tonic (h2's reason texts and initiators).
pub(crate) fn from_h2_reset(code: u32, initiator: &str) -> Status {
    let reason = match code {
        0 => "not a result of an error",
        1 => "unspecific protocol error detected",
        2 => "unexpected internal error encountered",
        3 => "flow-control protocol violated",
        4 => "settings ACK not received in timely manner",
        5 => "received frame when stream half-closed",
        6 => "frame with invalid size",
        7 => "refused stream before processing any application logic",
        8 => "stream no longer needed",
        9 => "unable to maintain the header compression context",
        10 => {
            "connection established in response to a CONNECT request was reset or abnormally closed"
        }
        11 => "detected excessive load generating behavior",
        12 => "security properties do not meet minimum requirements",
        13 => "endpoint requires HTTP/1.1",
        _ => "unknown reason",
    };
    let grpc = match code {
        0 | 1 | 2 | 3 | 4 | 9 | 10 => Code::Internal,
        7 => Code::Unavailable,
        8 => Code::Cancelled,
        11 => Code::ResourceExhausted,
        12 => Code::PermissionDenied,
        _ => Code::Unknown,
    };
    Status::new(
        grpc,
        alloc::format!("h2 protocol error: {initiator}: {reason}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_round_trip() {
        for v in 0..17 {
            assert_eq!(Code::from_u32(v).as_u32(), v);
        }
        assert_eq!(Code::from_u32(99), Code::Unknown);
    }

    #[test]
    fn message_round_trip() {
        let m = "50% done\n– ok? {x}";
        let enc = percent_encode(m);
        assert_eq!(enc, b"50%25%20done%0A%E2%80%93%20ok%3F%20%7Bx%7D");
        assert_eq!(percent_decode(&enc).unwrap(), m);
        assert_eq!(percent_decode(b"bad %zz %4").unwrap(), "bad %zz %4");
        assert!(percent_decode(b"%FF").is_err());
    }
}
