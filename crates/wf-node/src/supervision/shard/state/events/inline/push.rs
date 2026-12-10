//! Fast-path inline append for [`super::super::History`].

use std::sync::Arc;

use wf_application::commands::flow::record::FlowMeta;
use wf_domain::workflow::WorkflowRecord;

use super::super::super::super::image::event_kind_code;
use super::super::direct::has_extras;
use super::super::{History, Repr};
use super::{
    FastEvent, INLINE_EVENTS, INLINE_STATE_BUF, NEXT_LEASE, NEXT_NONE, NEXT_SHIFT, NEXT_SIGNED,
    NEXT_ZERO, REF_ERROR, REF_PAYLOAD, REF_RESULT, STATE_ARENA, STATE_CANCELLED, STATE_COMPLETED,
    STATE_FAILED, STATE_QUEUED, STATE_RUNNING, STATE_SHIFT,
};

#[inline]
fn encode_signed_delta(at: u64, next: u64) -> Option<u32> {
    let delta = if next >= at {
        i32::try_from(next.checked_sub(at)?).ok()?
    } else {
        let mag = i64::try_from(at.checked_sub(next)?).ok()?;
        i32::try_from(mag.checked_neg()?).ok()?
    };
    Some(u32::from_ne_bytes(delta.to_ne_bytes()))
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

enum StatePlacement<'a> {
    Builtin,
    Reuse(u8, u8),
    Append(&'a [u8]),
}

struct PreparedFast<'a> {
    at_delta: u32,
    next_delta: u32,
    version: u16,
    fence: u16,
    flags: u8,
    state_place: StatePlacement<'a>,
    lease_worker: Option<&'a [u8]>,
}

fn prepare_fast<'a>(
    record: &'a WorkflowRecord,
    new_base: u64,
    at: u64,
    existing_state: &[u8],
    existing_worker: Option<&[u8]>,
) -> Option<PreparedFast<'a>> {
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
    if let Some(lease) = record.lease() {
        if record.state() != b"running" || record.next_run_at() != Some(lease.deadline) {
            return None;
        }
        if existing_worker.is_some_and(|held| held != lease.worker.as_slice()) {
            return None;
        }
        let next_delta = u32::try_from(lease.deadline.get().checked_sub(at)?).ok()?;
        flags |= (NEXT_LEASE << NEXT_SHIFT) | (STATE_RUNNING << STATE_SHIFT);
        return Some(PreparedFast {
            at_delta,
            next_delta,
            version,
            fence,
            flags,
            state_place: StatePlacement::Builtin,
            lease_worker: Some(lease.worker.as_slice()),
        });
    }
    let (next_kind, next_delta) = match record.next_run_at() {
        None => (NEXT_NONE, 0),
        Some(next) if next.get() == 0 => (NEXT_ZERO, 0),
        Some(next) => (NEXT_SIGNED, encode_signed_delta(at, next.get())?),
    };
    flags |= next_kind << NEXT_SHIFT;
    let state_place = if let Some(tag) = builtin_state_tag(record.state()) {
        flags |= tag << STATE_SHIFT;
        StatePlacement::Builtin
    } else {
        let state = record.state();
        flags |= STATE_ARENA << STATE_SHIFT;
        if !existing_state.is_empty() && existing_state == state {
            StatePlacement::Reuse(0, u8::try_from(state.len()).ok()?)
        } else if existing_state.len().saturating_add(state.len()) <= INLINE_STATE_BUF {
            StatePlacement::Append(state)
        } else {
            return None;
        }
    };
    Some(PreparedFast {
        at_delta,
        next_delta,
        version,
        fence,
        flags,
        state_place,
        lease_worker: None,
    })
}

/// Attempts to append `record`'s latest event inline; returns `false` without
/// mutating `self` when any field requires spilling to `Repr::Encoded`.
#[inline]
pub(in super::super) fn try_push_inline(
    history: &mut History,
    record: &WorkflowRecord,
    priority: u8,
    meta: Option<&FlowMeta>,
    cap: u64,
    worker_arc: Option<&Arc<[u8]>>,
) -> bool {
    let Repr::Inline {
        base_at,
        events,
        worker,
        len,
        state_buf_len,
        priority: stored_priority,
        state_buf,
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
    let cur_state_len = usize::from(*state_buf_len);
    let existing_state = state_buf.get(..cur_state_len).unwrap_or_default();
    let Some(prepared) = prepare_fast(record, new_base, at, existing_state, worker.as_deref())
    else {
        return false;
    };
    let (state_off, state_len, new_state_buf_len) = match prepared.state_place {
        StatePlacement::Builtin => (0, 0, *state_buf_len),
        StatePlacement::Reuse(off, slen) => (off, slen, *state_buf_len),
        StatePlacement::Append(slice) => {
            let Some(end) = cur_state_len.checked_add(slice.len()) else {
                return false;
            };
            let (Ok(off), Ok(slen), Ok(next_len)) = (
                u8::try_from(cur_state_len),
                u8::try_from(slice.len()),
                u8::try_from(end),
            ) else {
                return false;
            };
            let Some(dst) = state_buf.get_mut(cur_state_len..end) else {
                return false;
            };
            dst.copy_from_slice(slice);
            (off, slen, next_len)
        }
    };
    let (kind, _, _) = record.latest_event_witness();
    let Some(slot) = events.get_mut(idx) else {
        return false;
    };
    if let Some(worker_bytes) = prepared.lease_worker
        && worker.is_none()
    {
        let shared = worker_arc
            .filter(|shared| shared.as_ref() == worker_bytes)
            .map_or_else(|| Arc::from(worker_bytes), Arc::clone);
        *worker = Some(shared);
    }
    *slot = FastEvent {
        at_delta: prepared.at_delta,
        next_delta: prepared.next_delta,
        version: prepared.version,
        fence: prepared.fence,
        kind: event_kind_code(kind),
        flags: prepared.flags,
        state_off,
        state_len,
    };
    if idx == 0 {
        *base_at = new_base;
        *stored_priority = priority;
    }
    *state_buf_len = new_state_buf_len;
    *len = len.saturating_add(1);
    true
}
