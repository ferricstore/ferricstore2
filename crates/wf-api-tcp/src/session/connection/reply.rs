//! Reply framing and outbound accounting for one connection's requests.

use std::ops::RangeFrom;
use std::sync::Arc;

use tokio::sync::mpsc::UnboundedSender;
use wf_application::commands::queue::ServiceError;

use crate::frame::{FLAG_CUSTOM_PAYLOAD, FLAG_NO_REPLY, HEADER_LEN, Header};
use crate::response::{self, ReplyTooLong};

use super::super::budget::{ConnBudget, Held, Permits};

#[cfg(test)]
mod tests;

/// The bad request a reply over the response limit becomes, in Elixir's
/// words.
const RESPONSE_LIMIT: &str = "ERR native response byte limit exceeded";

/// Maximum framed response length stored inline without heap allocation
/// (24-byte FSNP header + up to 38-byte body, keeping [`ReplyFrame`] 64 bytes).
pub(in super::super) const INLINE_REPLY_CAP: usize = 62;
/// Maximum reply body length that fits in [`ReplyFrame::Inline`].
pub(in super::super) const INLINE_BODY_CAP: usize = INLINE_REPLY_CAP - HEADER_LEN;

/// An outbound FSNP frame stored inline when `<= 62` bytes (covering `OK`,
/// `compact_ok_list`, `Nil`, `COUNT`, `PONG`, and empty claims with zero
/// cross-thread heap allocation) and on the heap otherwise.
#[derive(Debug)]
pub(in super::super) enum ReplyFrame {
    Inline {
        len: u8,
        bytes: [u8; INLINE_REPLY_CAP],
    },
    Heap(Vec<u8>),
}

impl ReplyFrame {
    pub(in super::super) const fn empty() -> Self {
        Self::Inline {
            len: 0,
            bytes: [0_u8; INLINE_REPLY_CAP],
        }
    }

    pub(in super::super) fn from_vec(bytes: Vec<u8>) -> Self {
        if bytes.is_empty() {
            Self::empty()
        } else {
            Self::Heap(bytes)
        }
    }

    pub(in super::super) fn as_slice(&self) -> &[u8] {
        match self {
            Self::Inline { len, bytes } => bytes.get(..usize::from(*len)).unwrap_or_default(),
            Self::Heap(bytes) => bytes.as_slice(),
        }
    }

    pub(in super::super) fn get(&self, range: RangeFrom<usize>) -> Option<&[u8]> {
        self.as_slice().get(range)
    }

    pub(in super::super) fn len(&self) -> usize {
        match self {
            Self::Inline { len, .. } => usize::from(*len),
            Self::Heap(bytes) => bytes.len(),
        }
    }

    pub(in super::super) fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// A reply frame, an unsolicited server-pushed frame, or an empty frame for a
/// request that wants no reply.
pub(in super::super) struct Outgoing {
    pub(super) lane: u32,
    pub(super) order: u64,
    pub(super) unsolicited: bool,
    pub(super) frame: ReplyFrame,
    pub(super) held: Held,
}

#[cfg(test)]
impl Outgoing {
    pub(in super::super) fn frame_bytes(&self) -> &[u8] {
        self.frame.as_slice()
    }
}
#[cfg(test)]
impl ReplyTo {
    pub(in super::super) const fn for_test(
        outgoing: UnboundedSender<Outgoing>,
        header: Header,
        order: u64,
        permits: Permits,
    ) -> Self {
        Self {
            outgoing,
            header,
            order,
            permits,
        }
    }
}

/// Encodes and enqueues an unsolicited server-pushed frame on lane 0 with
/// `request_id = 0` (ADR-037), respecting the connection's max response size
/// and outbound budget (ADR-017). Returns `false` if the connection is closed
/// or the outbound budget rejected the frame.
pub(in super::super) fn send_push_frame(
    outgoing: &UnboundedSender<Outgoing>,
    budget: &Arc<ConnBudget>,
    opcode: u16,
    body_cap: usize,
    encode: impl FnOnce(&mut Vec<u8>) -> Result<(), ReplyTooLong>,
) -> bool {
    let header = Header {
        flags: FLAG_CUSTOM_PAYLOAD,
        lane: 0,
        opcode,
        request_id: 0,
        body_len: 0,
    };
    let mut frame = Vec::with_capacity(HEADER_LEN.saturating_add(body_cap));
    frame.extend_from_slice(&[0_u8; HEADER_LEN]);
    if encode(&mut frame).is_err() {
        return false;
    }
    let body_len = frame.len().saturating_sub(HEADER_LEN);
    let Ok(len) = u32::try_from(body_len) else {
        return false;
    };
    if len > budget.max_response() {
        return false;
    }
    let Some(slot) = frame.get_mut(..HEADER_LEN) else {
        return false;
    };
    slot.copy_from_slice(&header.response_header(FLAG_CUSTOM_PAYLOAD, len));
    let bytes = u64::try_from(frame.len()).unwrap_or(u64::MAX);
    let Some(held) = budget.charge_outbound(bytes) else {
        return false;
    };
    outgoing
        .send(Outgoing {
            lane: 0,
            order: 0,
            unsolicited: true,
            frame: ReplyFrame::from_vec(frame),
            held,
        })
        .is_ok()
}

/// Where one request's reply goes.
pub(in super::super) struct ReplyTo {
    pub(super) outgoing: UnboundedSender<Outgoing>,
    pub(super) header: Header,
    pub(super) order: u64,
    pub(super) permits: Permits,
}

impl ReplyTo {
    /// Sends the reply frame: a body over the response limit becomes a bad
    /// request, one too large for a frame an error, and a reply that would
    /// pass the connection's or the node's outbound limit closes the
    /// connection instead. Bodies `<= INLINE_BODY_CAP` avoid heap allocation.
    pub(in super::super) fn send(self, flags: u8, body: &[u8]) {
        if self.header.flags & FLAG_NO_REPLY != 0 {
            self.finish(ReplyFrame::empty());
            return;
        }
        let max_response = self.permits.max_response();
        let over = u32::try_from(body.len()).map_or(true, |len| len > max_response);
        let frame = if over {
            ReplyFrame::from_vec(bad_request_frame(&self.header, RESPONSE_LIMIT))
        } else if let Some(inline) = inline_frame(&self.header, flags, body.len(), |dst| {
            dst.copy_from_slice(body);
        }) {
            inline
        } else {
            ReplyFrame::from_vec(encoded(&self.header, flags, body))
        };
        self.finish(frame);
    }

    /// Encodes a small reply body (`<= INLINE_BODY_CAP`) directly into an
    /// inline [`ReplyFrame`] with zero heap allocation.
    pub(in super::super) fn send_inline_body(
        self,
        flags: u8,
        body_len: usize,
        write: impl FnOnce(&mut [u8]),
    ) {
        if self.header.flags & FLAG_NO_REPLY != 0 {
            self.finish(ReplyFrame::empty());
            return;
        }
        let max_response = self.permits.max_response();
        let over = u32::try_from(body_len).map_or(true, |len| len > max_response);
        let frame = if over {
            ReplyFrame::from_vec(bad_request_frame(&self.header, RESPONSE_LIMIT))
        } else if let Some(inline) = inline_frame(&self.header, flags, body_len, write) {
            inline
        } else {
            ReplyFrame::from_vec(error_frame(
                &self.header,
                "ERR reply exceeds the frame limit",
            ))
        };
        self.finish(frame);
    }

    /// Sends a typed-binary `STATUS_OK` reply (e.g. `b"OK"` or `b"PONG"`),
    /// staying inline without heap allocation for texts `<= 31` bytes.
    pub(in super::super) fn send_ok_text(self, text: &[u8]) {
        let body_len = text.len().saturating_add(7);
        if body_len <= INLINE_BODY_CAP
            && let Ok(text_len) = u32::try_from(text.len())
        {
            let [s0, s1] = response::STATUS_OK.to_be_bytes();
            let [l0, l1, l2, l3] = text_len.to_be_bytes();
            let prefix = [s0, s1, 4, l0, l1, l2, l3];
            self.send_inline_body(0, body_len, |dst| copy_two(dst, &prefix, text));
            return;
        }
        self.send_with_cap(0, body_len, |out| response::ok_text_into(text, out));
    }

    /// Sends a compact `COMPACT_OK_LIST` (`0x81`) reply inline with zero heap
    /// allocation.
    pub(in super::super) fn send_compact_ok_list(self, count: usize) {
        if let Ok(len) = u32::try_from(count) {
            let [s0, s1] = response::STATUS_OK.to_be_bytes();
            let [l0, l1, l2, l3] = len.to_be_bytes();
            let body = [s0, s1, 0x81, l0, l1, l2, l3];
            self.send(FLAG_CUSTOM_PAYLOAD, &body);
            return;
        }
        self.send_with_cap(FLAG_CUSTOM_PAYLOAD, 7, |out| {
            response::compact_ok_list_into(count, out)
        });
    }

    /// Sends an empty claim reply (`0x80` compact or typed empty list) inline
    /// with zero heap allocation.
    pub(in super::super) fn send_empty_claim(self, compact: bool) {
        if compact {
            self.send(FLAG_CUSTOM_PAYLOAD, &[0, 0, 0x80, 0, 0, 0, 0]);
        } else {
            self.send(0, &[0, 0, 5, 0, 0, 0, 0]);
        }
    }

    /// Encodes a reply body directly into a single framed `Vec<u8>` (with the
    /// 24-byte header patched in place), avoiding an intermediate body copy.
    pub(in super::super) fn send_with(
        self,
        flags: u8,
        encode: impl FnOnce(&mut Vec<u8>) -> Result<(), ReplyTooLong>,
    ) {
        self.send_with_cap(flags, 64, encode);
    }

    /// Encodes a reply body directly into a single pre-sized framed `Vec<u8>`,
    /// avoiding both an intermediate body copy and header-growth reallocation.
    pub(in super::super) fn send_with_cap(
        self,
        flags: u8,
        body_cap: usize,
        encode: impl FnOnce(&mut Vec<u8>) -> Result<(), ReplyTooLong>,
    ) {
        self.send_with_dynamic_flags(body_cap, |out| {
            encode(out)?;
            Ok(flags)
        });
    }

    /// Encodes a reply body directly into a single pre-sized framed `Vec<u8>`,
    /// letting the encoder choose the reply frame flags (e.g., compact custom
    /// payload vs typed fallback).
    pub(in super::super) fn send_with_dynamic_flags(
        self,
        body_cap: usize,
        encode: impl FnOnce(&mut Vec<u8>) -> Result<u8, ReplyTooLong>,
    ) {
        if self.header.flags & FLAG_NO_REPLY != 0 {
            self.finish(ReplyFrame::empty());
            return;
        }
        let max_response = self.permits.max_response();
        let reserve_body = body_cap.min(usize::try_from(max_response).unwrap_or(usize::MAX));
        let mut frame = Vec::with_capacity(HEADER_LEN.saturating_add(reserve_body));
        frame.extend_from_slice(&[0_u8; HEADER_LEN]);
        let encoded = encode(&mut frame);
        let body_len = frame.len().saturating_sub(HEADER_LEN);
        let over = u32::try_from(body_len).map_or(true, |len| len > max_response);
        let Ok(flags) = encoded else {
            let err = error_frame(&self.header, "ERR reply exceeds the frame limit");
            self.finish(ReplyFrame::from_vec(err));
            return;
        };
        if over {
            frame = bad_request_frame(&self.header, RESPONSE_LIMIT);
        } else if let Ok(len) = u32::try_from(body_len)
            && let Some(slot) = frame.get_mut(..HEADER_LEN)
        {
            slot.copy_from_slice(&self.header.response_header(flags, len));
        } else {
            frame = error_frame(&self.header, "ERR reply exceeds the frame limit");
        }
        self.finish(ReplyFrame::from_vec(frame));
    }

    fn finish(self, frame: ReplyFrame) {
        let bytes = u64::try_from(frame.len()).unwrap_or(u64::MAX);
        let Some(held) = self.permits.charge(bytes) else {
            return;
        };
        // The writer is gone only when the connection closed.
        let _closed = self.outgoing.send(Outgoing {
            lane: self.header.lane,
            order: self.order,
            unsolicited: false,
            frame,
            held,
        });
    }
}

fn copy_two(dst: &mut [u8], first: &[u8], second: &[u8]) {
    if let Some((head, tail)) = dst.split_at_mut_checked(first.len()) {
        head.copy_from_slice(first);
        if let Some(rest) = tail.get_mut(..second.len()) {
            rest.copy_from_slice(second);
        }
    }
}

fn inline_frame(
    header: &Header,
    flags: u8,
    body_len: usize,
    write: impl FnOnce(&mut [u8]),
) -> Option<ReplyFrame> {
    if body_len > INLINE_BODY_CAP {
        return None;
    }
    let total = HEADER_LEN.saturating_add(body_len);
    let len_u8 = u8::try_from(total).ok()?;
    let body_u32 = u32::try_from(body_len).ok()?;
    let mut bytes = [0_u8; INLINE_REPLY_CAP];
    bytes
        .get_mut(..HEADER_LEN)?
        .copy_from_slice(&header.response_header(flags, body_u32));
    write(bytes.get_mut(HEADER_LEN..total)?);
    Some(ReplyFrame::Inline { len: len_u8, bytes })
}

fn bad_request_frame(header: &Header, message: &str) -> Vec<u8> {
    let mut frame = Vec::with_capacity(HEADER_LEN.saturating_add(160));
    frame.extend_from_slice(&[0_u8; HEADER_LEN]);
    if response::service_error_into(&ServiceError::BadRequest(message.to_owned()), &mut frame)
        .is_ok()
        && let Ok(len) = u32::try_from(frame.len().saturating_sub(HEADER_LEN))
        && let Some(slot) = frame.get_mut(..HEADER_LEN)
    {
        slot.copy_from_slice(&header.response_header(0, len));
        return frame;
    }
    Vec::new()
}

fn error_frame(header: &Header, message: &str) -> Vec<u8> {
    let mut frame = Vec::with_capacity(HEADER_LEN.saturating_add(160));
    frame.extend_from_slice(&[0_u8; HEADER_LEN]);
    if response::refusal_into(response::STATUS_ERROR, "error", message, &mut frame).is_ok()
        && let Ok(len) = u32::try_from(frame.len().saturating_sub(HEADER_LEN))
        && let Some(slot) = frame.get_mut(..HEADER_LEN)
    {
        slot.copy_from_slice(&header.response_header(0, len));
        return frame;
    }
    Vec::new()
}

/// The reply frame of `body` to `header`, or an error frame when it is
/// too long for one.
fn encoded(header: &Header, flags: u8, body: &[u8]) -> Vec<u8> {
    let mut frame = Vec::new();
    if header.encode_response(flags, body, &mut frame).is_ok() {
        return frame;
    }
    error_frame(header, "ERR reply exceeds the frame limit")
}
