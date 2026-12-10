//! FSNP v1 frame header (ADR-011).
//!
//! Every frame starts with 24 big-endian bytes: magic `FSNP`, version (`0x01`
//! for requests, `0x81` for responses), flags, lane `u32`, opcode `u16`,
//! request id `u64` and body length `u32`. The request id only correlates a
//! reply with its request on one connection; it is not a durable identity.

mod opcode;

use std::fmt;

/// Header length in bytes.
pub const HEADER_LEN: usize = 24;
/// Largest body length accepted or produced.
pub const MAX_BODY_BYTES: u32 = 16 * 1024 * 1024;
/// The body uses a compact (non-typed) payload layout.
pub const FLAG_CUSTOM_PAYLOAD: u8 = 0x02;
/// The body is compressed; this server never negotiates compression.
pub const FLAG_COMPRESSED: u8 = 0x08;
/// The client expects no reply.
pub const FLAG_NO_REPLY: u8 = 0x10;
/// More chunks of the same body follow; this server never negotiates chunking.
pub const FLAG_MORE_CHUNKS: u8 = 0x20;

const MAGIC: [u8; 4] = *b"FSNP";
const REQUEST_VERSION: u8 = 0x01;
const RESPONSE_VERSION: u8 = 0x81;

/// Opcodes this adapter implements. Every other opcode is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Opcode {
    /// Capability negotiation.
    Hello,
    /// `AUTH` (ADR-030).
    Auth,
    /// Liveness check.
    Ping,
    /// Orderly close.
    Quit,
    /// Capability query.
    Options,
    /// The slot table.
    Shards,
    /// Connection start.
    Startup,
    /// `FLOW.CLAIM_DUE` with a compact or typed-map body.
    FlowClaimDue,
    /// `FLOW.CREATE_MANY` with a typed-map body.
    FlowCreateMany,
    /// `FLOW.COMPLETE_MANY` with a compact body.
    FlowCompleteMany,
    /// `FLOW.COMPLETE_AND_CLAIM` with a compact body (ADR-036).
    FlowCompleteAndClaim,
    /// `FLOW.PUSH.SUBSCRIBE` with a compact body (ADR-037).
    FlowPushSubscribe,
    /// `FLOW.PUSH.CREDIT` with a compact body (ADR-037).
    FlowPushCredit,
    /// `FLOW.PUSH.UNSUBSCRIBE` with a compact body (ADR-037).
    FlowPushUnsubscribe,
    /// `FLOW.RECLAIM` with a typed-map body.
    FlowReclaim,
    /// Several commands in one typed frame.
    Pipeline,
    /// A command sent as text: its name and arguments.
    CommandExec,
    /// Any other Flow command with a typed-map body, by name (ADR-014).
    Flow(&'static str),
    /// A member role command with an `args` list body, by name (ADR-020).
    Cluster(&'static str),
}

/// A parsed request header.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    /// Flag bits.
    pub flags: u8,
    /// Lane; replies on one lane keep request order.
    pub lane: u32,
    /// Raw opcode, implemented or not.
    pub opcode: u16,
    /// Connection-local correlation number echoed in the reply.
    pub request_id: u64,
    /// Body length in bytes, at most [`MAX_BODY_BYTES`].
    pub body_len: u32,
}

/// A header that cannot start a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameError {
    /// The first four bytes are not `FSNP`.
    BadMagic,
    /// The version byte is not the request version.
    BadVersion(u8),
    /// The body is longer than [`MAX_BODY_BYTES`].
    TooLarge(u64),
}

impl fmt::Display for FrameError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BadMagic => formatter.write_str("frame magic is not FSNP"),
            Self::BadVersion(version) => {
                write!(formatter, "frame version {version:#04x} is not a request")
            }
            Self::TooLarge(length) => {
                write!(formatter, "frame body of {length} bytes exceeds the limit")
            }
        }
    }
}

impl std::error::Error for FrameError {}

impl Header {
    /// Parses the 24-byte header of a request frame.
    ///
    /// # Errors
    /// Refuses another magic, a non-request version or an oversized body.
    pub fn parse_request(bytes: [u8; HEADER_LEN]) -> Result<Self, FrameError> {
        let [
            m0,
            m1,
            m2,
            m3,
            version,
            flags,
            l0,
            l1,
            l2,
            l3,
            o0,
            o1,
            r0,
            r1,
            r2,
            r3,
            r4,
            r5,
            r6,
            r7,
            b0,
            b1,
            b2,
            b3,
        ] = bytes;
        if [m0, m1, m2, m3] != MAGIC {
            return Err(FrameError::BadMagic);
        }
        if version != REQUEST_VERSION {
            return Err(FrameError::BadVersion(version));
        }
        let body_len = u32::from_be_bytes([b0, b1, b2, b3]);
        if body_len > MAX_BODY_BYTES {
            return Err(FrameError::TooLarge(u64::from(body_len)));
        }
        Ok(Self {
            flags,
            lane: u32::from_be_bytes([l0, l1, l2, l3]),
            opcode: u16::from_be_bytes([o0, o1]),
            request_id: u64::from_be_bytes([r0, r1, r2, r3, r4, r5, r6, r7]),
            body_len,
        })
    }

    /// Builds the 24-byte reply frame header for `flags` and `body_len`.
    #[must_use]
    pub(crate) fn response_header(&self, flags: u8, body_len: u32) -> [u8; HEADER_LEN] {
        let [m0, m1, m2, m3] = MAGIC;
        let [l0, l1, l2, l3] = self.lane.to_be_bytes();
        let [o0, o1] = self.opcode.to_be_bytes();
        let [r0, r1, r2, r3, r4, r5, r6, r7] = self.request_id.to_be_bytes();
        let [b0, b1, b2, b3] = body_len.to_be_bytes();
        [
            m0,
            m1,
            m2,
            m3,
            RESPONSE_VERSION,
            flags,
            l0,
            l1,
            l2,
            l3,
            o0,
            o1,
            r0,
            r1,
            r2,
            r3,
            r4,
            r5,
            r6,
            r7,
            b0,
            b1,
            b2,
            b3,
        ]
    }

    /// Appends the reply frame for this request: the same lane, opcode and
    /// request id, the response version, `flags` and `body`.
    ///
    /// A reply may be longer than a request frame ([`MAX_BODY_BYTES`]): the
    /// session bounds replies by its response limit, as Elixir's
    /// `native_max_response_bytes` does.
    ///
    /// # Errors
    /// Refuses a body too long for the frame's `u32` length; nothing is
    /// appended.
    pub fn encode_response(
        &self,
        flags: u8,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), FrameError> {
        let body_len = u32::try_from(body.len())
            .map_err(|_| FrameError::TooLarge(u64::try_from(body.len()).unwrap_or(u64::MAX)))?;
        out.reserve(HEADER_LEN.saturating_add(body.len()));
        out.extend_from_slice(&self.response_header(flags, body_len));
        out.extend_from_slice(body);
        Ok(())
    }
}
