//! Compact 88-byte inline fast-path storage for short Flow lifecycles
//! (Create -> Claim -> Complete) with zero heap allocation and zero varint
//! encoding while hot, spilling seamlessly to [`super::EncodedHistory`] on
//! overflow or non-fast-path fields.
//!
//! Arbitrary-length worker names live in a shared `Option<Arc<[u8]>>` so long
//! SDK worker ids (e.g. 55-byte UUID-prefixed names) stay inline without
//! spilling, and `next_run_at == Some(0)` or `next_run_at < at` (within
//! +/-24.8 days) stay inline without spilling on Create.

mod push;

pub(super) use push::try_push_inline;

use wf_application::commands::flow::history::{HistoryEvent, HistoryKind};
use wf_domain::history::EventKind;

use super::super::super::command::{bin, optional_u64};
use super::direct::{write_bytes, write_varint};
use super::{EncodedHistory, kind_code, kind_of};

/// Maximum fast-path events kept inline (fits Create -> Claim -> Complete).
pub(super) const INLINE_EVENTS: usize = 3;

/// Shared inline byte buffer for non-builtin custom state names (keeps
/// `size_of::<History>() == 88`; built-in states use 0 bytes and lease
/// worker ids of any length use `Option<Arc<[u8]>>`).
pub(super) const INLINE_STATE_BUF: usize = 12;

const REF_PAYLOAD: u8 = 1 << 0;
const REF_RESULT: u8 = 1 << 1;
const REF_ERROR: u8 = 1 << 2;

const NEXT_SHIFT: u8 = 3;
const NEXT_MASK: u8 = 0b11;
const NEXT_NONE: u8 = 0;
const NEXT_ZERO: u8 = 1;
const NEXT_SIGNED: u8 = 2;
const NEXT_LEASE: u8 = 3;

const STATE_SHIFT: u8 = 5;
const STATE_MASK: u8 = 0b111;
const STATE_RUNNING: u8 = 0;
const STATE_COMPLETED: u8 = 1;
const STATE_FAILED: u8 = 2;
const STATE_CANCELLED: u8 = 3;
const STATE_QUEUED: u8 = 4;
const STATE_ARENA: u8 = 7;

const BUILTIN_STATES: [&[u8]; 5] = [b"running", b"completed", b"failed", b"cancelled", b"queued"];

/// One compact 16-byte fast-path event stored inline inside [`super::Repr::Inline`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct FastEvent {
    at_delta: u32,
    next_delta: u32,
    version: u16,
    fence: u16,
    kind: u8,
    flags: u8,
    state_off: u8,
    state_len: u8,
}

impl FastEvent {
    pub(super) const EMPTY: Self = Self {
        at_delta: 0,
        next_delta: 0,
        version: 0,
        fence: 0,
        kind: 0,
        flags: 0,
        state_off: 0,
        state_len: 0,
    };

    #[inline]
    pub(super) fn at(&self, base_at: u64) -> u64 {
        base_at.saturating_add(u64::from(self.at_delta))
    }

    #[inline]
    const fn next_kind(&self) -> u8 {
        (self.flags >> NEXT_SHIFT) & NEXT_MASK
    }

    #[inline]
    fn state_bytes<'a>(&self, state_buf: &'a [u8; INLINE_STATE_BUF]) -> &'a [u8] {
        let tag = (self.flags >> STATE_SHIFT) & STATE_MASK;
        if tag == STATE_ARENA {
            let start = usize::from(self.state_off);
            let end = start.saturating_add(usize::from(self.state_len));
            state_buf.get(start..end).unwrap_or_default()
        } else {
            BUILTIN_STATES
                .get(usize::from(tag))
                .copied()
                .unwrap_or_default()
        }
    }

    pub(super) fn to_history_event(
        self,
        base_at: u64,
        priority: u8,
        state_buf: &[u8; INLINE_STATE_BUF],
        worker: Option<&[u8]>,
    ) -> HistoryEvent {
        let at = self.at(base_at);
        let next_kind = self.next_kind();
        let next_run_at = decode_next_run(at, next_kind, self.next_delta);
        let lease = (next_kind == NEXT_LEASE).then(|| {
            (
                worker.unwrap_or_default().to_vec(),
                at.saturating_add(u64::from(self.next_delta)),
            )
        });
        HistoryEvent {
            kind: kind_of(self.kind).unwrap_or(HistoryKind::Event(EventKind::Created)),
            at,
            version: u64::from(self.version),
            state: self.state_bytes(state_buf).to_vec(),
            fence: u64::from(self.fence),
            attempts: 0,
            lease,
            next_run_at,
            priority,
            refs: [
                (self.flags & REF_PAYLOAD != 0).then_some(1),
                (self.flags & REF_RESULT != 0).then_some(1),
                (self.flags & REF_ERROR != 0).then_some(1),
            ],
            retry: None,
            extras: Default::default(),
        }
    }
}

#[inline]
fn decode_next_run(at: u64, next_kind: u8, next_delta: u32) -> Option<u64> {
    match next_kind {
        NEXT_ZERO => Some(0),
        NEXT_SIGNED => {
            let signed = i32::from_ne_bytes(next_delta.to_ne_bytes());
            at.checked_add_signed(i64::from(signed))
        }
        NEXT_LEASE => Some(at.saturating_add(u64::from(next_delta))),
        _ => None,
    }
}

#[inline]
pub(super) fn encode_fast_event(
    out: &mut Vec<u8>,
    base_at: u64,
    priority: u8,
    state_buf: &[u8; INLINE_STATE_BUF],
    worker: Option<&[u8]>,
    event: &FastEvent,
) {
    let at = event.at(base_at);
    out.push(event.kind);
    write_varint(out, at);
    write_varint(out, u64::from(event.version));
    write_varint(out, u64::from(event.fence));
    out.push(0);
    write_bytes(out, event.state_bytes(state_buf));
    let next_kind = event.next_kind();
    if next_kind == NEXT_LEASE {
        let deadline = at.saturating_add(u64::from(event.next_delta));
        out.push(1);
        write_bytes(out, worker.unwrap_or_default());
        write_varint(out, deadline);
        write_varint(out, deadline.saturating_add(1));
    } else {
        out.push(0);
        match decode_next_run(at, next_kind, event.next_delta) {
            None => out.push(0),
            Some(next) => write_varint(out, next.saturating_add(1)),
        }
    }
    let tail = [
        priority,
        u8::from(event.flags & REF_PAYLOAD != 0),
        u8::from(event.flags & REF_RESULT != 0),
        u8::from(event.flags & REF_ERROR != 0),
        0,
        0,
    ];
    out.extend_from_slice(&tail);
}

/// Encodes one inline [`FastEvent`] directly into the snapshot history format
/// (`image::history::encode`) with zero intermediate heap allocations.
pub(super) fn encode_fast_snapshot(
    out: &mut Vec<u8>,
    base_at: u64,
    priority: u8,
    state_buf: &[u8; INLINE_STATE_BUF],
    worker: Option<&[u8]>,
    event: &FastEvent,
) -> Option<()> {
    let at = event.at(base_at);
    out.push(kind_of(event.kind).map_or(0, kind_code));
    out.extend_from_slice(&at.to_be_bytes());
    out.extend_from_slice(&u64::from(event.version).to_be_bytes());
    bin(out, event.state_bytes(state_buf))?;
    out.extend_from_slice(&u64::from(event.fence).to_be_bytes());
    out.extend_from_slice(&0_u64.to_be_bytes());
    let next_kind = event.next_kind();
    if next_kind == NEXT_LEASE {
        let deadline = at.saturating_add(u64::from(event.next_delta));
        out.push(1);
        bin(out, worker.unwrap_or_default())?;
        out.extend_from_slice(&deadline.to_be_bytes());
    } else {
        out.push(0);
    }
    optional_u64(out, decode_next_run(at, next_kind, event.next_delta));
    out.push(priority);
    for flag in [REF_PAYLOAD, REF_RESULT, REF_ERROR] {
        optional_u64(out, (event.flags & flag != 0).then_some(1));
    }
    // `retry: None` (1 byte) + 7 absent `extras` (7 bytes).
    out.extend_from_slice(&[0_u8; 8]);
    Some(())
}

/// Encodes inline events into `(bytes, count, last_start)` without modifying `self`.
pub(super) fn materialize_inline(
    base_at: u64,
    events: &[FastEvent; INLINE_EVENTS],
    len: u8,
    priority: u8,
    state_buf: &[u8; INLINE_STATE_BUF],
    worker: Option<&[u8]>,
    reserve_cap: usize,
) -> EncodedHistory {
    let count = u32::from(len);
    let mut bytes = Vec::with_capacity(reserve_cap);
    let mut last_start = 0_u32;
    for event in events.iter().take(usize::from(len)) {
        last_start = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
        encode_fast_event(&mut bytes, base_at, priority, state_buf, worker, event);
    }
    EncodedHistory {
        bytes,
        count,
        last_start,
        ..EncodedHistory::default()
    }
}
