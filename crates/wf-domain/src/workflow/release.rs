//! A worker hands its Flow back without spending an attempt (ADR-048).

use wf_types::version::TimestampMillis;

use crate::history::EventKind;
use crate::lease::LeaseGuard;
use crate::value::Counter;

use super::plan::mark_event;
use super::validation::{next_version, require_running_lease, retry_run_state, validate_run_at};
use super::{DomainError, MAX_EXACT_MILLIS, WorkflowRecord};

/// What the lease's holder asks.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Release {
    /// The lease and fence it holds.
    pub guard: LeaseGuard,
    /// Explicit committed command time.
    pub now: TimestampMillis,
    /// When the Flow is due; `now` when absent.
    pub run_at: Option<TimestampMillis>,
}

/// The record after `release`: back in the state it ran from, without its
/// lease, its attempts and values as they were and its fence raised, so that
/// nothing the old holder sends is accepted.
///
/// # Errors
/// Refuses a reserved internal id, a time or fence beyond exact milliseconds,
/// a caller that does not hold the running lease, and an exhausted counter.
pub fn release(record: &WorkflowRecord, release: &Release) -> Result<WorkflowRecord, DomainError> {
    if record
        .id
        .as_bytes()
        .starts_with(b"__ferricstore_schedule__:")
    {
        return Err(DomainError::ReservedId);
    }
    if release.now.get() > MAX_EXACT_MILLIS {
        return Err(DomainError::NowTooLarge);
    }
    if release.guard.fence.get() > MAX_EXACT_MILLIS {
        return Err(DomainError::FenceTooLarge);
    }
    let run_at = release.run_at.unwrap_or(release.now);
    validate_run_at(run_at)?;
    require_running_lease(record, &release.guard)?;
    let mut next = fenced_off(record.clone())?;
    next.version = next_version(record)?;
    next.state.set_slice(retry_run_state(record));
    next.run_state = None;
    next.updated_at = release.now;
    next.next_run_at = Some(run_at);
    next.lease = None;
    mark_event(&mut next, EventKind::Transitioned);
    Ok(next)
}

/// `record` with its fence raised, and its latest event's with it, so that
/// nothing the holder of a lease at the fence before sends is accepted.
///
/// # Errors
/// Refuses an exhausted fence.
pub fn fenced_off(mut record: WorkflowRecord) -> Result<WorkflowRecord, DomainError> {
    record.fence = record
        .fence
        .checked_next()
        .ok_or(DomainError::CounterOverflow(Counter::Fence))?;
    record.latest_event.fence = record.fence;
    Ok(record)
}
