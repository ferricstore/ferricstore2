//! The fields beyond the record after an accepted mutation (ADR-014): its
//! attributes, state metadata, values and kept versions, and the terminal
//! retention it starts.

use wf_application::commands::flow::meta;
use wf_application::commands::flow::mutate::{Change, Mutation};
use wf_application::commands::flow::record::{
    FlowMeta, RETAINED_ERROR, RETAINED_PAYLOAD, RETAINED_RESULT,
};
use wf_application::commands::queue::{Partition, ServiceError};
use wf_domain::retry::RetryDecision;
use wf_domain::workflow::{WorkflowRecord, WorkflowStatus};

use super::release::Decided;

/// The state whose metadata a mutation updates.
fn meta_state<'a>(mutation: &'a Mutation, record: &'a WorkflowRecord) -> &'a [u8] {
    match &mutation.change {
        Change::Transition { to, .. } | Change::StepContinue { to, .. } => to,
        Change::Complete { .. } => b"completed",
        Change::Fail { .. } => b"failed",
        Change::Cancel { .. } => b"cancelled",
        Change::Retry { .. } | Change::Release { .. } | Change::ExtendLease { .. } => {
            record.run_state().unwrap_or(record.state())
        }
    }
}

/// Whether the Flow ended.
fn ended(record: &WorkflowRecord) -> bool {
    matches!(
        record.status(),
        WorkflowStatus::Completed | WorkflowStatus::Failed | WorkflowStatus::Cancelled
    )
}

/// How often the Flow was released since it last moved on (ADR-048): by a
/// transition, by a step, or by a retry that ran out and left it in another
/// state to run from. One that ended the Flow keeps the count, to be read.
fn releases(mutation: &Mutation, current: &FlowMeta, decided: &Decided) -> u64 {
    let ran_out = decided
        .retry
        .as_ref()
        .is_some_and(|retry| retry.decision == RetryDecision::Exhausted);
    match &mutation.change {
        Change::Transition { .. } | Change::StepContinue { .. } => 0,
        _ if ran_out && !ended(&decided.record) => 0,
        _ => current.releases.saturating_add(u64::from(decided.released)),
    }
}

/// The fields beyond the record after an accepted mutation.
pub(super) fn updated_meta(
    (mutation, partition): (&Mutation, &Partition),
    current: &FlowMeta,
    (previous, decided): (&WorkflowRecord, &Decided),
    wall: u64,
) -> Result<FlowMeta, ServiceError> {
    let record = &decided.record;
    let mut next = current.clone();
    next.releases = releases(mutation, current, decided);
    let version = record.version();
    next.attributes = meta::update_attributes(
        &current.attributes,
        &mutation.attributes_merge,
        &mutation.attributes_delete,
    )?;
    next.state_meta = meta::merge_state_meta(
        &current.state_meta,
        meta_state(mutation, record),
        &mutation.state_meta,
    )?;
    let values = (&mutation.values, &mutation.override_values);
    super::super::value::write_values(&mut next, values.0, values.1, version)?;
    super::super::value::drop_values(&mut next, &mutation.drop_values);
    super::super::value::attach(&mut next, &mutation.value_refs, partition)?;
    if let Some(reference) = &mutation.payload_ref {
        super::super::value::check_slot(partition, reference)?;
        next.payload_ref = Some(reference.clone());
    }
    let (payload, result, error, ttl) = match &mutation.change {
        Change::Transition { payload, .. } | Change::StepContinue { payload, .. } => {
            (payload.is_some(), false, false, None)
        }
        Change::Retry { payload, error, .. } => (payload.is_some(), false, error.is_some(), None),
        // Past its limit it is a retry, whose error names the limit.
        Change::Release { .. } => (false, false, !decided.released, None),
        Change::Complete {
            payload,
            result,
            ttl_ms,
        } => (payload.is_some(), result.is_some(), false, *ttl_ms),
        Change::Fail {
            payload,
            error,
            ttl_ms,
        } => (payload.is_some(), false, error.is_some(), *ttl_ms),
        Change::Cancel { reason, ttl_ms, .. } => (false, false, reason.is_some(), *ttl_ms),
        Change::ExtendLease { .. } => (false, false, false, None),
    };
    // Replaced values stay readable under their versions (ADR-016 phase
    // C).
    if payload {
        if let Some(old) = previous.payload() {
            next.retain_value((RETAINED_PAYLOAD, b"", current.payload_version), old);
        }
        next.payload_version = version;
        // A payload given now replaces a stored value named as one (G16).
        next.payload_ref = None;
    }
    if result {
        if let Some(old) = previous.result() {
            next.retain_value((RETAINED_RESULT, b"", current.result_version), old);
        }
        next.result_version = version;
    }
    if error {
        if let Some(old) = previous.error() {
            next.retain_value((RETAINED_ERROR, b"", current.error_version), old);
        }
        next.error_version = version;
    }
    if ended(record) {
        next.ttl_ms = ttl;
        // Retention starts at the command's time, never before the wall
        // clock (Elixir's `flow_stamp_terminal_retention`).
        let start = record.updated_at().get().max(wall);
        next.terminal_until = Some(start.saturating_add(ttl.unwrap_or(current.retention_ttl_ms)));
    }
    Ok(next)
}
