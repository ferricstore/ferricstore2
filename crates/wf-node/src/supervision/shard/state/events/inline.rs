//! Compact 96-byte inline fast-path storage for short Flow lifecycles
//! (Create -> Claim -> Complete) with zero heap allocation and zero varint
//! encoding while hot, spilling seamlessly to [`super::EncodedHistory`] on
//! overflow or non-fast-path fields.

use wf_application::commands::flow::history::{HistoryEvent, HistoryKind};
use wf_application::commands::flow::record::FlowMeta;
use wf_domain::history::EventKind;
use wf_domain::workflow::WorkflowRecord;

use super::super::super::image::event_kind_code;
use super::direct::{has_extras, write_bytes, write_varint};
use super::{EncodedHistory, History, Repr, kind_of};

/// Maximum fast-path events kept inline (fits Create -> Claim -> Complete).
pub(super) const INLINE_EVENTS: usize = 3;

/// Shared inline byte arena for non-builtin state names and lease worker ids
/// (36 bytes fits a full UUID worker id while keeping `size_of::<History>() == 96`).
pub(super) const INLINE_BUF: usize = 36;

const REF_PAYLOAD: u8 = 1 << 0;
const REF_RESULT: u8 = 1 << 1;
const REF_ERROR: u8 = 1 << 2;
const HAS_NEXT_RUN: u8 = 1 << 3;
const HAS_LEASE: u8 = 1 << 4;
const STATE_SHIFT: u8 = 5;
const STATE_MASK: u8 = 0b111;

const STATE_RUNNING: u8 = 0;
const STATE_COMPLETED: u8 = 1;
const STATE_FAILED: u8 = 2;
const STATE_CANCELLED: u8 = 3;
const STATE_QUEUED: u8 = 4;
const STATE_ARENA: u8 = 7;

const BUILTIN_STATES: [&[u8]; 5] = [b"running", b"completed", b"failed", b"cancelled", b"queued"];

/// One compact 16-byte fast-path event stored inline inside [`History::Inline`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct FastEvent {
    at_delta: u32,
    next_delta: u32,
    version: u16,
    fence: u16,
    kind: u8,
    flags: u8,
    str_off: u8,
    str_len: u8,
}

impl FastEvent {
    pub(super) const EMPTY: Self = Self {
        at_delta: 0,
        next_delta: 0,
        version: 0,
        fence: 0,
        kind: 0,
        flags: 0,
        str_off: 0,
        str_len: 0,
    };

    #[inline]
    pub(super) fn at(&self, base_at: u64) -> u64 {
        base_at.saturating_add(u64::from(self.at_delta))
    }

    #[inline]
    fn state_bytes<'a>(&self, buf: &'a [u8; INLINE_BUF]) -> &'a [u8] {
        let tag = (self.flags >> STATE_SHIFT) & STATE_MASK;
        if tag == STATE_ARENA {
            slice_arena(buf, self.str_off, self.str_len)
        } else {
            BUILTIN_STATES
                .get(usize::from(tag))
                .copied()
                .unwrap_or_default()
        }
    }

    #[inline]
    fn worker_bytes<'a>(&self, buf: &'a [u8; INLINE_BUF]) -> &'a [u8] {
        slice_arena(buf, self.str_off, self.str_len)
    }

    pub(super) fn to_history_event(
        self,
        base_at: u64,
        priority: u8,
        buf: &[u8; INLINE_BUF],
    ) -> HistoryEvent {
        let at = self.at(base_at);
        let next_run_at = (self.flags & (HAS_NEXT_RUN | HAS_LEASE) != 0)
            .then(|| at.saturating_add(u64::from(self.next_delta)));
        let lease = (self.flags & HAS_LEASE != 0).then(|| {
            (
                self.worker_bytes(buf).to_vec(),
                at.saturating_add(u64::from(self.next_delta)),
            )
        });
        HistoryEvent {
            kind: kind_of(self.kind).unwrap_or(HistoryKind::Event(EventKind::Created)),
            at,
            version: u64::from(self.version),
            state: self.state_bytes(buf).to_vec(),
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
fn slice_arena(buf: &[u8; INLINE_BUF], off: u8, len: u8) -> &[u8] {
    let start = usize::from(off);
    let end = start.saturating_add(usize::from(len));
    buf.get(start..end).unwrap_or_default()
}

#[inline]
fn builtin_state_tag(state: &[u8]) -> Option<u8> {
    match state {
        b"running" => Some(STATE_RUNNING),
        b"completed" => Some(STATE_COMPLETED),
        b"failed" => Some(STATE_FAILED),
        b"cancelled" => Some(STATE_CANCELLED),
        b"queued" => Some(STATE_QUEUED),
        _ => None,
    }
}

#[inline]
pub(super) fn encode_fast_event(
    out: &mut Vec<u8>,
    base_at: u64,
    priority: u8,
    buf: &[u8; INLINE_BUF],
    event: &FastEvent,
) {
    let at = event.at(base_at);
    out.push(event.kind);
    write_varint(out, at);
    write_varint(out, u64::from(event.version));
    write_varint(out, u64::from(event.fence));
    out.push(0);
    write_bytes(out, event.state_bytes(buf));
    if event.flags & HAS_LEASE != 0 {
        let deadline = at.saturating_add(u64::from(event.next_delta));
        out.push(1);
        write_bytes(out, event.worker_bytes(buf));
        write_varint(out, deadline);
        write_varint(out, deadline.saturating_add(1));
    } else {
        out.push(0);
        if event.flags & HAS_NEXT_RUN != 0 {
            let next = at.saturating_add(u64::from(event.next_delta));
            write_varint(out, next.saturating_add(1));
        } else {
            out.push(0);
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

/// Encodes inline events into `(bytes, count, last_start)` without modifying `self`.
pub(super) fn materialize_inline(
    base_at: u64,
    events: &[FastEvent; INLINE_EVENTS],
    len: u8,
    priority: u8,
    buf: &[u8; INLINE_BUF],
    reserve_cap: usize,
) -> EncodedHistory {
    let count = u32::from(len);
    let mut bytes = Vec::with_capacity(reserve_cap);
    let mut last_start = 0_u32;
    for event in events.iter().take(usize::from(len)) {
        last_start = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
        encode_fast_event(&mut bytes, base_at, priority, buf, event);
    }
    EncodedHistory {
        bytes,
        count,
        last_start,
    }
}

struct PreparedFast<'a> {
    at_delta: u32,
    next_delta: u32,
    version: u16,
    fence: u16,
    flags: u8,
    arena_slice: Option<&'a [u8]>,
}

fn prepare_fast(
    record: &WorkflowRecord,
    new_base: u64,
    at: u64,
    cur_buf: usize,
) -> Option<PreparedFast<'_>> {
    let version = u16::try_from(record.version()).ok()?;
    let fence = u16::try_from(record.fence().get()).ok()?;
    let at_delta = u32::try_from(at.checked_sub(new_base)?).ok()?;
    let mut flags = 0_u8;
    if record.payload().is_some() {
        flags |= REF_PAYLOAD;
    }
    if record.result().is_some() {
        flags |= REF_RESULT;
    }
    if record.error().is_some() {
        flags |= REF_ERROR;
    }
    let (next_delta, arena_slice) = if let Some(lease) = record.lease() {
        if record.state() != b"running" || record.next_run_at() != Some(lease.deadline) {
            return None;
        }
        let delta = u32::try_from(lease.deadline.get().checked_sub(at)?).ok()?;
        if cur_buf.saturating_add(lease.worker.len()) > INLINE_BUF {
            return None;
        }
        flags |= HAS_LEASE | HAS_NEXT_RUN | (STATE_RUNNING << STATE_SHIFT);
        (delta, Some(lease.worker.as_slice()))
    } else {
        let delta = match record.next_run_at() {
            Some(next) => {
                flags |= HAS_NEXT_RUN;
                u32::try_from(next.get().checked_sub(at)?).ok()?
            }
            None => 0,
        };
        if let Some(tag) = builtin_state_tag(record.state()) {
            flags |= tag << STATE_SHIFT;
            (delta, None)
        } else {
            let state = record.state();
            if cur_buf.saturating_add(state.len()) > INLINE_BUF {
                return None;
            }
            flags |= STATE_ARENA << STATE_SHIFT;
            (delta, Some(state))
        }
    };
    Some(PreparedFast {
        at_delta,
        next_delta,
        version,
        fence,
        flags,
        arena_slice,
    })
}

/// Attempts to append `record`'s latest event inline; returns `false` without
/// mutating `self` when any field requires spilling to `Repr::Encoded`.
#[inline]
pub(super) fn try_push_inline(
    history: &mut History,
    record: &WorkflowRecord,
    priority: u8,
    meta: Option<&FlowMeta>,
    cap: u64,
) -> bool {
    let Repr::Inline {
        base_at,
        events,
        len,
        buf_len,
        priority: stored_priority,
        buf,
    } = &mut history.0
    else {
        return false;
    };
    let idx = usize::from(*len);
    if idx >= INLINE_EVENTS
        || u64::from(*len) >= cap.max(1)
        || (idx > 0 && *stored_priority != priority)
        || record.attempts() != 0
    {
        return false;
    }
    if let Some(m) = meta
        && (has_extras(m)
            || (record.payload().is_some() && m.payload_version != 1)
            || (record.result().is_some() && m.result_version != 1)
            || (record.error().is_some() && m.error_version != 1))
    {
        return false;
    }
    let new_base = if idx == 0 {
        record.updated_at().get()
    } else {
        *base_at
    };
    let prev_at = idx
        .checked_sub(1)
        .and_then(|last| events.get(last))
        .map_or(0, |event| event.at(*base_at));
    let at = record.updated_at().get().max(prev_at);
    let cur_buf = usize::from(*buf_len);
    let Some(prepared) = prepare_fast(record, new_base, at, cur_buf) else {
        return false;
    };
    let (str_off, str_len, new_buf_len) = match prepared.arena_slice {
        Some(slice) => {
            let Some(end) = cur_buf.checked_add(slice.len()) else {
                return false;
            };
            let (Ok(off), Ok(slen), Ok(next_len)) = (
                u8::try_from(cur_buf),
                u8::try_from(slice.len()),
                u8::try_from(end),
            ) else {
                return false;
            };
            let Some(dst) = buf.get_mut(cur_buf..end) else {
                return false;
            };
            dst.copy_from_slice(slice);
            (off, slen, next_len)
        }
        None => (0, 0, *buf_len),
    };
    let (kind, _, _) = record.latest_event_witness();
    let Some(slot) = events.get_mut(idx) else {
        return false;
    };
    *slot = FastEvent {
        at_delta: prepared.at_delta,
        next_delta: prepared.next_delta,
        version: prepared.version,
        fence: prepared.fence,
        kind: event_kind_code(kind),
        flags: prepared.flags,
        str_off,
        str_len,
    };
    if idx == 0 {
        *base_at = new_base;
        *stored_priority = priority;
    }
    *buf_len = new_buf_len;
    *len = len.saturating_add(1);
    true
}
