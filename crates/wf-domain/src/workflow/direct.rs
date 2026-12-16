//! Zero-clone direct creation and in-place claim/completion for the queue fast
//! path (ADR-015): identical validation and state transitions to [`super::reduce`],
//! without allocating intermediate command structs, `HistoryEntry` strings, or
//! duplicate payload/result buffers.

use wf_types::identity::RecordId;
use wf_types::version::{Fence, TimestampMillis};

use crate::history::{EventKind, LatestEvent};
use crate::lease::{Lease, LeaseToken};
use crate::value::small_bytes::{SmallBytes, WorkerBytes};
use crate::value::{Counter, DomainError, InputField};

use super::plan::mark_event;
use super::validation::{
    lease_deadline, next_version, require_nonempty, retry_run_state, terminal_state,
    validate_run_at,
};
use super::{FlowValue, MAX_EXACT_MILLIS, Outcome, WorkflowRecord};

/// Inputs for [`create_direct`], storing short type/state bytes inline and
/// moving `id` and `payload` straight into the new record.
#[derive(Debug)]
pub struct DirectCreate<'a> {
    /// Validated record id.
    pub id: RecordId,
    /// Committed creation timestamp.
    pub now: TimestampMillis,
    /// Binary workflow type.
    pub workflow_type: &'a [u8],
    /// Initial state.
    pub state: &'a [u8],
    /// Optional scheduled run time (defaults to `now`).
    pub run_at: Option<TimestampMillis>,
    /// Optional initial payload.
    pub payload: Option<Vec<u8>>,
}

/// Borrowed inputs for [`claim_in_place`].
#[derive(Debug, Clone, Copy)]
pub struct DirectClaim<'a> {
    /// Flow id bytes, verified against the record.
    pub id: &'a [u8],
    /// Committed claim timestamp.
    pub now: TimestampMillis,
    /// State expected before the claim.
    pub expected_state: &'a [u8],
    /// Claiming worker bytes.
    pub worker: &'a [u8],
    /// Opaque lease token bytes.
    pub token: &'a [u8],
    /// Lease duration in milliseconds.
    pub lease_ms: u64,
    /// Whether this reclaims an expired running lease.
    pub reclaim: bool,
}

/// Inputs for [`complete_in_place`]; `result` is moved straight into the record.
#[derive(Debug)]
pub struct DirectComplete<'a> {
    /// Flow id bytes, verified against the record.
    pub id: &'a [u8],
    /// Committed completion timestamp.
    pub now: TimestampMillis,
    /// Caller's lease token bytes.
    pub token: &'a [u8],
    /// Caller's fencing token.
    pub fence: Fence,
    /// Optional completion result, moved without copying.
    pub result: Option<Vec<u8>>,
}

/// Shared preflight check on reserved ids and exact-millisecond timestamps.
pub(super) fn preflight_id_now(id: &[u8], now: TimestampMillis) -> Result<(), DomainError> {
    if id.starts_with(b"__ferricstore_schedule__:") {
        return Err(DomainError::ReservedId);
    }
    if now.get() > MAX_EXACT_MILLIS {
        return Err(DomainError::NowTooLarge);
    }
    Ok(())
}

/// Creates a new [`WorkflowRecord`] directly, moving owned buffers in without
/// cloning or constructing a `HistoryEntry`.
///
/// # Errors
/// Returns the exact refusal [`super::reduce`] returns for the same inputs.
pub fn create_direct(
    existing: Option<&WorkflowRecord>,
    input: DirectCreate<'_>,
) -> Result<WorkflowRecord, DomainError> {
    preflight_id_now(input.id.as_bytes(), input.now)?;
    if existing.is_some_and(|current| current.id != input.id) {
        return Err(DomainError::NotFound);
    }
    require_nonempty(input.workflow_type, InputField::Type)?;
    if input.workflow_type == b"__ferricstore_schedule" {
        return Err(DomainError::ReservedType);
    }
    require_nonempty(input.state, InputField::State)?;
    if input.state == b"running" {
        return Err(DomainError::RunningTransition);
    }
    let run_at = input.run_at.unwrap_or(input.now);
    validate_run_at(run_at)?;
    if existing.is_some() {
        return Err(DomainError::AlreadyExists);
    }
    Ok(WorkflowRecord {
        id: input.id,
        workflow_type: SmallBytes::from_slice(input.workflow_type),
        state: SmallBytes::from_slice(input.state),
        version: 1,
        fence: Fence::new(0),
        attempts: 0,
        created_at: input.now,
        updated_at: input.now,
        next_run_at: Some(run_at),
        run_state: None,
        lease: None,
        payload: input.payload.map(FlowValue::Bytes),
        result: None,
        error: None,
        latest_event: LatestEvent {
            kind: EventKind::Created,
            version: 1,
            fence: Fence::new(0),
        },
    })
}

/// Decides and applies a claim or reclaim directly in `record` without cloning
/// into intermediate command or `RecordId` structs.
///
/// # Errors
/// Returns the exact refusal [`super::reduce`] returns for the same inputs.
pub fn claim_in_place(
    record: &mut WorkflowRecord,
    input: DirectClaim<'_>,
) -> Result<Outcome, DomainError> {
    if input.token.is_empty() {
        return Err(DomainError::EmptyValue(InputField::LeaseToken));
    }
    preflight_id_now(input.id, input.now)?;
    if record.id.as_bytes() != input.id {
        return Err(DomainError::NotFound);
    }
    require_nonempty(input.expected_state, InputField::State)?;
    require_nonempty(input.worker, InputField::Worker)?;
    let deadline = lease_deadline(input.now, input.lease_ms)?;
    let ownership_eligible = if input.reclaim {
        record.state == b"running" && record.lease.is_some()
    } else {
        record.state != b"running" && record.lease.is_none()
    };
    if record.state != input.expected_state
        || !ownership_eligible
        || terminal_state(&record.state)
        || record.next_run_at.is_none_or(|run_at| run_at > input.now)
    {
        return Ok(Outcome::NotEligible);
    }
    let version = next_version(record)?;
    let fence = record
        .fence
        .checked_next()
        .ok_or(DomainError::CounterOverflow(Counter::Fence))?;
    let token = LeaseToken::from_slice(input.token)?;
    if input.reclaim {
        if record.run_state.as_deref().is_none_or(<[u8]>::is_empty) {
            record.run_state = Some(SmallBytes::from_slice(retry_run_state(record)));
        }
    } else {
        let previous = std::mem::replace(&mut record.state, SmallBytes::from_slice(b"running"));
        record.run_state = Some(previous);
    }
    record.version = version;
    record.fence = fence;
    record.updated_at = input.now;
    record.next_run_at = Some(deadline);
    if let Some(existing) = record.lease.as_deref_mut() {
        existing.worker = WorkerBytes::from_slice(input.worker);
        existing.token = token;
        existing.deadline = deadline;
    } else {
        record.lease = Some(Box::new(Lease {
            worker: WorkerBytes::from_slice(input.worker),
            token,
            deadline,
        }));
    }
    mark_event(record, EventKind::Claimed);
    Ok(Outcome::Changed)
}

/// Decides and applies a completion directly in `record`, moving `input.result`
/// without copying or allocating a temporary `LeaseToken`.
///
/// # Errors
/// Returns the exact refusal [`super::reduce`] returns for the same inputs.
pub fn complete_in_place(
    record: &mut WorkflowRecord,
    input: DirectComplete<'_>,
) -> Result<Outcome, DomainError> {
    if input.token.is_empty() {
        return Err(DomainError::EmptyValue(InputField::LeaseToken));
    }
    preflight_id_now(input.id, input.now)?;
    if input.fence.get() > MAX_EXACT_MILLIS {
        return Err(DomainError::FenceTooLarge);
    }
    if record.id.as_bytes() != input.id {
        return Err(DomainError::NotFound);
    }
    if record.state == b"completed" && record.fence == input.fence {
        return Ok(Outcome::LegacyNoop);
    }
    let lease_matches = record.state == b"running"
        && record
            .lease
            .as_ref()
            .is_some_and(|lease| lease.token.as_bytes() == input.token)
        && record.fence == input.fence;
    if !lease_matches {
        return Err(DomainError::StaleLease);
    }
    let version = next_version(record)?;
    record.version = version;
    record.state.set_slice(b"completed");
    record.updated_at = input.now;
    record.next_run_at = None;
    record.lease = None;
    record.result = input.result.map(FlowValue::Bytes);
    mark_event(record, EventKind::Completed);
    Ok(Outcome::Changed)
}
