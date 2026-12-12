//! Zero-clone in-place lifecycle reducers for `EXTEND_LEASE`, `TRANSITION`,
//! and `STEP_CONTINUE`, plus re-exports for `FAIL`, `RETRY`, and `CANCEL`.

mod terminal;
#[cfg(test)]
mod terminal_tests;

pub use terminal::{
    DirectCancel, DirectFail, DirectRetry, DirectRetryOutcome, cancel_in_place, fail_in_place,
    retry_in_place,
};

use wf_types::version::{Fence, TimestampMillis};

use crate::history::EventKind;
use crate::value::small_bytes::SmallBytes;
use crate::value::{Counter, DomainError, InputField};

use super::direct::preflight_id_now;
use super::lifecycle::step_token;
use super::plan::mark_event;
use super::validation::{
    lease_deadline, next_version, require_fence, require_nonempty, retry_run_state, terminal_state,
    validate_run_at,
};
use super::{MAX_EXACT_MILLIS, Outcome, WorkflowRecord};

/// Borrowed inputs for [`extend_lease_in_place`].
#[derive(Debug, Clone, Copy)]
pub struct DirectExtendLease<'a> {
    /// Flow id bytes, verified against the record.
    pub id: &'a [u8],
    /// Committed timestamp.
    pub now: TimestampMillis,
    /// Caller's lease token bytes.
    pub token: &'a [u8],
    /// Caller's fencing token.
    pub fence: Fence,
    /// New lease duration in milliseconds from `now`.
    pub lease_ms: u64,
}

/// Borrowed inputs for [`transition_in_place`].
#[derive(Debug, Clone, Copy)]
pub struct DirectTransition<'a> {
    /// Flow id bytes, verified against the record.
    pub id: &'a [u8],
    /// Committed timestamp.
    pub now: TimestampMillis,
    /// Expected current state bytes.
    pub from: &'a [u8],
    /// Target non-terminal state bytes.
    pub to: &'a [u8],
    /// Caller's fencing token.
    pub fence: Fence,
    /// Caller's lease token bytes (`Some` if leased, `None` if unleased).
    pub token: Option<&'a [u8]>,
    /// Optional scheduled run time (defaults to `now`).
    pub run_at: Option<TimestampMillis>,
}

/// Borrowed inputs for [`step_continue_in_place`].
#[derive(Debug, Clone, Copy)]
pub struct DirectStepContinue<'a> {
    /// Flow id bytes, verified against the record.
    pub id: &'a [u8],
    /// Committed timestamp.
    pub now: TimestampMillis,
    /// Expected current logical `run_state`.
    pub from: &'a [u8],
    /// Target logical `run_state`.
    pub to: &'a [u8],
    /// Caller's current lease token bytes.
    pub token: &'a [u8],
    /// Caller's current fencing token.
    pub fence: Fence,
    /// New lease duration in milliseconds from `now`.
    pub lease_ms: u64,
    /// Optional expected lease owner bytes.
    pub worker: Option<&'a [u8]>,
}

pub(super) fn preflight_guarded(
    record: &WorkflowRecord,
    id: &[u8],
    now: TimestampMillis,
    fence: Fence,
) -> Result<(), DomainError> {
    preflight_id_now(id, now)?;
    if fence.get() > MAX_EXACT_MILLIS {
        return Err(DomainError::FenceTooLarge);
    }
    if record.id.as_bytes() != id {
        return Err(DomainError::NotFound);
    }
    Ok(())
}

pub(super) fn require_running_lease_bytes(
    record: &WorkflowRecord,
    token: &[u8],
    fence: Fence,
) -> Result<(), DomainError> {
    let matches = record.state == b"running"
        && record
            .lease
            .as_ref()
            .is_some_and(|lease| lease.token.as_bytes() == token)
        && record.fence == fence;
    if matches {
        Ok(())
    } else {
        Err(DomainError::StaleLease)
    }
}

/// Extends a running lease directly in `record`.
///
/// # Errors
/// Returns the exact refusal [`super::reduce_public`] returns for the same inputs.
pub fn extend_lease_in_place(
    record: &mut WorkflowRecord,
    input: DirectExtendLease<'_>,
) -> Result<Outcome, DomainError> {
    if input.token.is_empty() {
        return Err(DomainError::EmptyValue(InputField::LeaseToken));
    }
    preflight_guarded(record, input.id, input.now, input.fence)?;
    let deadline = lease_deadline(input.now, input.lease_ms)?;
    require_running_lease_bytes(record, input.token, input.fence)?;
    let version = next_version(record)?;
    let Some(lease) = record.lease.as_mut() else {
        return Err(DomainError::StaleLease);
    };
    record.version = version;
    record.updated_at = input.now;
    record.next_run_at = Some(deadline);
    lease.deadline = deadline;
    mark_event(record, EventKind::LeaseExtended);
    Ok(Outcome::Changed)
}

/// Transitions a Flow directly in `record` without payload replacement.
///
/// # Errors
/// Returns the exact refusal [`super::reduce_public`] returns for the same inputs.
pub fn transition_in_place(
    record: &mut WorkflowRecord,
    input: DirectTransition<'_>,
) -> Result<Outcome, DomainError> {
    if input.token.is_some_and(<[u8]>::is_empty) {
        return Err(DomainError::EmptyValue(InputField::LeaseToken));
    }
    preflight_guarded(record, input.id, input.now, input.fence)?;
    require_nonempty(input.from, InputField::From)?;
    require_nonempty(input.to, InputField::To)?;
    if input.to == b"running" {
        return Err(DomainError::RunningTransition);
    }
    let run_at = input.run_at.unwrap_or(input.now);
    validate_run_at(run_at)?;
    if record.state == input.to
        && !terminal_state(input.to)
        && record.lease.is_none()
        && record.fence == input.fence
    {
        return Ok(Outcome::LegacyNoop);
    }
    if record.state != input.from {
        return Err(DomainError::WrongState);
    }
    if terminal_state(&record.state) {
        return Err(DomainError::Terminal);
    }
    require_fence(record, input.fence)?;
    if record.lease.as_ref().map(|lease| lease.token.as_bytes()) != input.token {
        return Err(DomainError::StaleLease);
    }
    if terminal_state(input.to) {
        return Err(DomainError::TerminalTransition);
    }
    let version = next_version(record)?;
    record.version = version;
    record.state.set_slice(input.to);
    record.updated_at = input.now;
    record.next_run_at = Some(run_at);
    record.lease = None;
    mark_event(record, EventKind::Transitioned);
    Ok(Outcome::Changed)
}

/// Continues a running Flow to its next logical state directly in `record`.
///
/// # Errors
/// Returns the exact refusal [`super::reduce_public`] returns for the same inputs.
pub fn step_continue_in_place(
    record: &mut WorkflowRecord,
    input: DirectStepContinue<'_>,
) -> Result<Outcome, DomainError> {
    if input.token.is_empty() {
        return Err(DomainError::EmptyValue(InputField::LeaseToken));
    }
    preflight_guarded(record, input.id, input.now, input.fence)?;
    require_nonempty(input.from, InputField::From)?;
    require_nonempty(input.to, InputField::To)?;
    if input.to == b"running" {
        return Err(DomainError::RunningTransition);
    }
    let deadline = lease_deadline(input.now, input.lease_ms)?;
    require_running_lease_bytes(record, input.token, input.fence)?;
    if retry_run_state(record) != input.from {
        return Err(DomainError::WrongState);
    }
    let lease = record.lease.as_ref().ok_or(DomainError::StaleLease)?;
    if lease.worker.is_empty()
        || input
            .worker
            .is_some_and(|worker| worker != lease.worker.as_slice())
    {
        return Err(DomainError::StaleLease);
    }
    if terminal_state(input.to) {
        return Err(DomainError::TerminalTransition);
    }
    let version = next_version(record)?;
    let fence = record
        .fence
        .checked_next()
        .ok_or(DomainError::CounterOverflow(Counter::Fence))?;
    let token = step_token(&lease.worker, input.now, fence)?;
    let Some(lease) = record.lease.as_mut() else {
        return Err(DomainError::StaleLease);
    };
    record.version = version;
    record.fence = fence;
    record.run_state = Some(SmallBytes::from_slice(input.to));
    record.updated_at = input.now;
    record.next_run_at = Some(deadline);
    lease.token = token;
    lease.deadline = deadline;
    mark_event(record, EventKind::StepContinued);
    Ok(Outcome::Changed)
}
