//! Reply framing and outbound accounting for one connection's requests.

use std::sync::Arc;

use tokio::sync::mpsc::UnboundedSender;
use wf_application::commands::queue::ServiceError;

use crate::frame::{FLAG_CUSTOM_PAYLOAD, FLAG_NO_REPLY, HEADER_LEN, Header};
use crate::response::ReplyTooLong;

use super::super::budget::{ConnBudget, Held, Permits};

/// The bad request a reply over the response limit becomes, in Elixir's
/// words.
const RESPONSE_LIMIT: &str = "ERR native response byte limit exceeded";

/// A reply frame, an unsolicited server-pushed frame, or an empty frame for a
/// request that wants no reply.
pub(in super::super) struct Outgoing {
    pub(super) lane: u32,
    pub(super) order: u64,
    pub(super) unsolicited: bool,
    pub(super) frame: Vec<u8>,
    pub(super) held: Held,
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
            frame,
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
    /// connection instead.
    pub(in super::super) fn send(self, flags: u8, body: &[u8]) {
        let mut frame = Vec::new();
        if self.header.flags & FLAG_NO_REPLY == 0 {
            let max_response = self.permits.max_response();
            let over = u32::try_from(body.len()).map_or(true, |len| len > max_response);
            if over {
                frame = bad_request_frame(&self.header, RESPONSE_LIMIT);
            } else {
                frame = encoded(&self.header, flags, body);
            }
        }
        self.finish(frame);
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
        let mut frame = Vec::new();
        if self.header.flags & FLAG_NO_REPLY == 0 {
            let max_response = self.permits.max_response();
            let reserve_body = body_cap.min(usize::try_from(max_response).unwrap_or(usize::MAX));
            frame.reserve(HEADER_LEN.saturating_add(reserve_body));
            frame.extend_from_slice(&[0_u8; HEADER_LEN]);
            let encoded = encode(&mut frame);
            let body_len = frame.len().saturating_sub(HEADER_LEN);
            let over = u32::try_from(body_len).map_or(true, |len| len > max_response);
            let Ok(flags) = encoded else {
                let err = error_frame(&self.header, "ERR reply exceeds the frame limit");
                self.finish(err);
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
        }
        self.finish(frame);
    }

    fn finish(self, frame: Vec<u8>) {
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

fn bad_request_frame(header: &Header, message: &str) -> Vec<u8> {
    let mut frame = Vec::with_capacity(HEADER_LEN.saturating_add(160));
    frame.extend_from_slice(&[0_u8; HEADER_LEN]);
    if crate::response::service_error_into(
        &ServiceError::BadRequest(message.to_owned()),
        &mut frame,
    )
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
    if crate::response::refusal_into(crate::response::STATUS_ERROR, "error", message, &mut frame)
        .is_ok()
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
