//! Ordinary create and mutation of one explicitly selected claim candidate.

use wf_types::version::{Fence, TimestampMillis};

use crate::claim::Claim;
use crate::history::{EventKind, LatestEvent};
use crate::lease::{Lease, LeaseToken};
use crate::value::small_bytes::{SmallBytes, WorkerBytes};
use crate::value::{Counter, InputField};

use super::plan::{changed_plan, noop_plan};
use super::validation::{
    lease_deadline, next_version, require_nonempty, retry_run_state, terminal_state,
    validate_run_at,
};
use super::{
    CommittedCommand, Create, DomainError, FlowValue, Outcome, StartAndClaim, TransitionPlan,
    WorkflowRecord,
};

pub(super) fn create_record(
    record: Option<&WorkflowRecord>,
    command: &CommittedCommand,
    create: &Create,
) -> Result<TransitionPlan, DomainError> {
    require_nonempty(&create.workflow_type, InputField::Type)?;
    if create.workflow_type == b"__ferricstore_schedule" {
        return Err(DomainError::ReservedType);
    }
    require_nonempty(&create.state, InputField::State)?;
    if create.state == b"running" {
        return Err(DomainError::RunningTransition);
    }
    let run_at = create.run_at.unwrap_or(command.now);
    validate_run_at(run_at)?;
    if record.is_some() {
        return Err(DomainError::AlreadyExists);
    }
    let next = WorkflowRecord {
        id: command.id.clone(),
        workflow_type: SmallBytes::from_slice(&create.workflow_type),
        state: SmallBytes::from_slice(&create.state),
        version: 1,
        fence: Fence::new(0),
        attempts: 0,
        created_at: command.now,
        updated_at: command.now,
        next_run_at: Some(run_at),
        run_state: None,
        lease: None,
        payload: create.payload.clone().map(FlowValue::Bytes),
        result: None,
        error: None,
        latest_event: LatestEvent {
            kind: EventKind::Created,
            version: 1,
            fence: Fence::new(0),
        },
    };
    Ok(changed_plan(None, next, EventKind::Created, command.now))
}

pub(super) fn start_and_claim_record(
    record: Option<&WorkflowRecord>,
    command: &CommittedCommand,
    start: &StartAndClaim,
) -> Result<TransitionPlan, DomainError> {
    if record.is_some() {
        return Err(DomainError::AlreadyExists);
    }
    require_nonempty(&start.workflow_type, InputField::Type)?;
    if start.workflow_type == b"__ferricstore_schedule" {
        return Err(DomainError::ReservedType);
    }
    require_nonempty(&start.state, InputField::State)?;
    if start.state == b"running" {
        return Err(DomainError::RunningTransition);
    }
    if terminal_state(&start.state) {
        return Err(DomainError::TerminalTransition);
    }
    require_nonempty(&start.worker, InputField::Worker)?;
    let deadline = lease_deadline(command.now, start.lease_ms)?;
    let mut token = start.worker.clone();
    token.push(b':');
    token.extend_from_slice(command.now.get().to_string().as_bytes());
    token.extend_from_slice(b":1");
    let token = LeaseToken::new(token)?;
    let next = WorkflowRecord {
        id: command.id.clone(),
        workflow_type: SmallBytes::from_slice(&start.workflow_type),
        state: SmallBytes::from_slice(b"running"),
        version: 1,
        fence: Fence::new(1),
        attempts: 1,
        created_at: command.now,
        updated_at: command.now,
        next_run_at: Some(deadline),
        run_state: Some(SmallBytes::from_slice(&start.state)),
        lease: Some(Box::new(Lease {
            worker: WorkerBytes::from_slice(&start.worker),
            token,
            deadline,
        })),
        payload: start.payload.clone().map(FlowValue::Bytes),
        result: None,
        error: None,
        latest_event: LatestEvent {
            kind: EventKind::Created,
            version: 1,
            fence: Fence::new(1),
        },
    };
    Ok(changed_plan(None, next, EventKind::Created, command.now))
}

/// What an eligible claim decided before it changes anything: the lease
/// deadline and the record's next version and fence.
#[derive(Clone, Copy, Debug)]
pub(super) struct Claiming {
    deadline: TimestampMillis,
    version: u64,
    fence: Fence,
}

/// Checks a claim (or reclaim) of `record`: `None` when the Flow is not
/// eligible.
pub(super) fn claim_check(
    record: &WorkflowRecord,
    command: &CommittedCommand,
    claim: &Claim,
    reclaim: bool,
) -> Result<Option<Claiming>, DomainError> {
    require_nonempty(&claim.expected_state, InputField::State)?;
    require_nonempty(&claim.worker, InputField::Worker)?;
    let deadline = lease_deadline(command.now, claim.lease_ms)?;
    let ownership_eligible = if reclaim {
        record.state == b"running" && record.lease.is_some()
    } else {
        record.state != b"running" && record.lease.is_none()
    };
    if record.state != claim.expected_state
        || !ownership_eligible
        || terminal_state(&record.state)
        || record.next_run_at.is_none_or(|run_at| run_at > command.now)
    {
        return Ok(None);
    }
    let version = next_version(record)?;
    let fence = record
        .fence
        .checked_next()
        .ok_or(DomainError::CounterOverflow(Counter::Fence))?;
    Ok(Some(Claiming {
        deadline,
        version,
        fence,
    }))
}

/// Makes the claim [`claim_check`] decided in `record`: it runs, leased to
/// the claim's worker, and remembers the state it ran from.
pub(super) fn claim_change(
    record: &mut WorkflowRecord,
    command: &CommittedCommand,
    (claim, reclaim): (&Claim, bool),
    decided: Claiming,
) {
    let run_state = if reclaim {
        // Already `running`.
        SmallBytes::from_slice(retry_run_state(record))
    } else {
        std::mem::replace(&mut record.state, SmallBytes::from_slice(b"running"))
    };
    record.version = decided.version;
    record.fence = decided.fence;
    record.updated_at = command.now;
    record.next_run_at = Some(decided.deadline);
    record.run_state = Some(run_state);
    record.lease = Some(Box::new(Lease {
        worker: WorkerBytes::from_slice(&claim.worker),
        token: claim.token.clone(),
        deadline: decided.deadline,
    }));
}

pub(super) fn claim_record(
    record: &WorkflowRecord,
    command: &CommittedCommand,
    claim: &Claim,
    reclaim: bool,
) -> Result<TransitionPlan, DomainError> {
    let Some(decided) = claim_check(record, command, claim, reclaim)? else {
        return Ok(noop_plan(Outcome::NotEligible));
    };
    let mut next = record.clone();
    claim_change(&mut next, command, (claim, reclaim), decided);
    Ok(changed_plan(
        Some(record),
        next,
        EventKind::Claimed,
        command.now,
    ))
}
