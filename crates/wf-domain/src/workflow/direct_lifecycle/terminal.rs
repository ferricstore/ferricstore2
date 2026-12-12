//! Zero-clone in-place reducers for `FAIL`, `RETRY`, and `CANCEL`.

use wf_types::version::{Fence, TimestampMillis};

use crate::history::EventKind;
use crate::policy::RetryPolicy;
use crate::retry::source_retry_jitter;
use crate::value::small_bytes::SmallBytes;
use crate::value::{Counter, DomainError, InputField};

use super::super::direct::preflight_id_now;
use super::super::plan::mark_event;
use super::super::retry_transition::duplicate_retry;
use super::super::validation::{
    next_version, require_fence, require_nonempty, retry_run_state, terminal_state, validate_run_at,
};
use super::super::{FlowValue, MAX_EXACT_MILLIS, Outcome, WorkflowRecord};
use super::{preflight_guarded, require_running_lease_bytes};

/// Inputs for [`fail_in_place`]; `error` is moved straight into the record.
#[derive(Debug)]
pub struct DirectFail<'a> {
    /// Flow id bytes, verified against the record.
    pub id: &'a [u8],
    /// Committed timestamp.
    pub now: TimestampMillis,
    /// Caller's lease token bytes.
    pub token: &'a [u8],
    /// Caller's fencing token.
    pub fence: Fence,
    /// Optional failure error bytes, moved without copying.
    pub error: Option<Vec<u8>>,
}

/// Inputs for [`retry_in_place`]; `error` is moved straight into the record.
#[derive(Debug)]
pub struct DirectRetry<'a> {
    /// Flow id bytes, verified against the record.
    pub id: &'a [u8],
    /// Committed timestamp.
    pub now: TimestampMillis,
    /// Caller's lease token bytes.
    pub token: &'a [u8],
    /// Caller's fencing token.
    pub fence: Fence,
    /// Caller-supplied explicit `run_at_ms`, if any.
    pub explicit_run_at: Option<TimestampMillis>,
    /// Pre-committed `run_at` when replaying a logged delta retry; `None` live.
    pub committed_run_at: Option<TimestampMillis>,
    /// Optional error bytes, moved without copying.
    pub error: Option<Vec<u8>>,
}

/// Outcome of [`retry_in_place`].
#[derive(Debug)]
pub enum DirectRetryOutcome {
    /// Idempotent duplicate retry; record left unchanged.
    LegacyNoop,
    /// Default retry limit exceeded; record left unchanged so caller can fall
    /// back to the full policy reducer.
    Exhausted,
    /// Scheduled back into `run_state` at `run_at`.
    Scheduled {
        /// Committed `next_run_at`.
        run_at: TimestampMillis,
        /// Logical state the Flow returned to.
        run_state: SmallBytes,
        /// Previous error replaced by a newly supplied `Some(error)`, if any.
        replaced_error: Option<FlowValue>,
    },
}

/// Inputs for [`cancel_in_place`]; `reason` is moved straight into the record.
#[derive(Debug)]
pub struct DirectCancel<'a> {
    /// Flow id bytes, verified against the record.
    pub id: &'a [u8],
    /// Committed timestamp.
    pub now: TimestampMillis,
    /// Caller's fencing token.
    pub fence: Fence,
    /// Caller's lease token bytes (`Some` if leased, `None` if unleased).
    pub token: Option<&'a [u8]>,
    /// Optional expected current state guard.
    pub expected_state: Option<&'a [u8]>,
    /// Optional expected version guard.
    pub expected_version: Option<u64>,
    /// Optional cancellation reason stored as `error`.
    pub reason: Option<Vec<u8>>,
}

/// Fails a running Flow directly in `record`, returning any previous error
/// replaced by a newly provided `Some(error)`.
///
/// # Errors
/// Returns the exact refusal [`super::super::reduce_public`] returns for the same inputs.
pub fn fail_in_place(
    record: &mut WorkflowRecord,
    input: DirectFail<'_>,
) -> Result<(Outcome, Option<FlowValue>), DomainError> {
    if input.token.is_empty() {
        return Err(DomainError::EmptyValue(InputField::LeaseToken));
    }
    preflight_guarded(record, input.id, input.now, input.fence)?;
    if record.state == b"failed" && record.fence == input.fence {
        return Ok((Outcome::LegacyNoop, None));
    }
    require_running_lease_bytes(record, input.token, input.fence)?;
    let version = next_version(record)?;
    let had_new = input.error.is_some();
    let replaced = std::mem::replace(&mut record.error, input.error.map(FlowValue::Bytes));
    record.version = version;
    record.state.set_slice(b"failed");
    record.updated_at = input.now;
    record.next_run_at = None;
    record.lease = None;
    mark_event(record, EventKind::Failed);
    Ok((Outcome::Changed, had_new.then_some(replaced).flatten()))
}

/// Retries a running Flow directly in `record` under the default retry policy
/// (or with a pre-committed `run_at` during WAL replay).
///
/// # Errors
/// Returns the exact refusal [`super::super::reduce_public`] returns for the same inputs.
pub fn retry_in_place(
    record: &mut WorkflowRecord,
    input: DirectRetry<'_>,
) -> Result<DirectRetryOutcome, DomainError> {
    if input.token.is_empty() {
        return Err(DomainError::EmptyValue(InputField::LeaseToken));
    }
    preflight_id_now(input.id, input.now)?;
    if input.fence.get() > MAX_EXACT_MILLIS {
        return Err(DomainError::FenceTooLarge);
    }
    if let Some(run_at) = input.explicit_run_at {
        validate_run_at(run_at)?;
    }
    if record.id.as_bytes() != input.id {
        return Err(DomainError::NotFound);
    }
    if input.committed_run_at.is_none()
        && duplicate_retry(record, input.fence, input.explicit_run_at)
    {
        return Ok(DirectRetryOutcome::LegacyNoop);
    }
    require_running_lease_bytes(record, input.token, input.fence)?;
    let attempts = record
        .attempts
        .checked_add(1)
        .ok_or(DomainError::CounterOverflow(Counter::Attempts))?;
    let run_at = if let Some(committed) = input.committed_run_at {
        validate_run_at(committed)?;
        committed
    } else {
        let policy = RetryPolicy::default();
        if !policy.attempt_allowed(attempts) {
            return Ok(DirectRetryOutcome::Exhausted);
        }
        if let Some(time) = input.explicit_run_at {
            time
        } else {
            let jitter = source_retry_jitter(record.id.as_bytes(), attempts, input.now.get());
            policy.next_run_at(input.now, attempts, jitter)?
        }
    };
    let version = next_version(record)?;
    let run_state = SmallBytes::from_slice(retry_run_state(record));
    let had_new = input.error.is_some();
    let replaced = std::mem::replace(&mut record.error, input.error.map(FlowValue::Bytes));
    record.version = version;
    record.state = run_state.clone();
    record.run_state = None;
    record.attempts = attempts;
    record.updated_at = input.now;
    record.next_run_at = Some(run_at);
    record.lease = None;
    mark_event(record, EventKind::Retry);
    Ok(DirectRetryOutcome::Scheduled {
        run_at,
        run_state,
        replaced_error: had_new.then_some(replaced).flatten(),
    })
}

/// Cancels a non-terminal Flow directly in `record`, returning any previous
/// error replaced by a newly provided `Some(reason)`.
///
/// # Errors
/// Returns the exact refusal [`super::super::reduce_public`] returns for the same inputs.
pub fn cancel_in_place(
    record: &mut WorkflowRecord,
    input: DirectCancel<'_>,
) -> Result<(Outcome, Option<FlowValue>), DomainError> {
    if input.token.is_some_and(<[u8]>::is_empty) {
        return Err(DomainError::EmptyValue(InputField::LeaseToken));
    }
    preflight_guarded(record, input.id, input.now, input.fence)?;
    if let Some(expected_state) = input.expected_state {
        require_nonempty(expected_state, InputField::ExpectState)?;
    }
    if input
        .expected_version
        .is_some_and(|version| version > MAX_EXACT_MILLIS)
    {
        return Err(DomainError::ExpectedVersionTooLarge);
    }
    if input
        .expected_version
        .is_some_and(|version| version != record.version)
    {
        return Err(DomainError::WrongVersion);
    }
    if input
        .expected_state
        .is_some_and(|state| state != record.state.as_slice())
    {
        return Err(DomainError::WrongState);
    }
    require_fence(record, input.fence)?;
    if terminal_state(&record.state) {
        return Err(DomainError::Terminal);
    }
    if record.lease.as_ref().map(|lease| lease.token.as_bytes()) != input.token {
        return Err(DomainError::StaleLease);
    }
    let version = next_version(record)?;
    let had_new = input.reason.is_some();
    let replaced = std::mem::replace(&mut record.error, input.reason.map(FlowValue::Bytes));
    record.version = version;
    record.state.set_slice(b"cancelled");
    record.updated_at = input.now;
    record.next_run_at = None;
    record.lease = None;
    mark_event(record, EventKind::Cancelled);
    Ok((Outcome::Changed, had_new.then_some(replaced).flatten()))
}
