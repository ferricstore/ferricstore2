//! Zero-clone direct/in-place domain helpers for orchestration commands
//! (`FLOW.START_AND_CLAIM`, `FLOW.SIGNAL`, `FLOW.SPAWN_CHILDREN`, and child
//! group parent transitions; Wave 10B).

use wf_types::identity::RecordId;
use wf_types::version::{Fence, TimestampMillis};

use crate::history::{EventKind, LatestEvent};
use crate::lease::Lease;
use crate::value::small_bytes::{SmallBytes, WorkerBytes};
use crate::value::{DomainError, InputField};

use super::direct::preflight_id_now;
use super::lifecycle::step_token;
use super::validation::{lease_deadline, next_version, require_nonempty, terminal_state};
use super::{FlowValue, WorkflowRecord};

/// Inputs for [`start_and_claim_direct`], moving `id` and `payload` straight
/// into the new claimed [`WorkflowRecord`] without cloning.
#[derive(Debug)]
pub struct DirectStartAndClaim<'a> {
    /// Validated Flow id.
    pub id: RecordId,
    /// Committed start timestamp.
    pub now: TimestampMillis,
    /// Binary workflow type.
    pub workflow_type: &'a [u8],
    /// Initial logical state (stored in `run_state`; physical state becomes `running`).
    pub state: &'a [u8],
    /// Claiming worker bytes.
    pub worker: &'a [u8],
    /// Lease duration in milliseconds.
    pub lease_ms: u64,
    /// Optional initial payload, moved without copying.
    pub payload: Option<Vec<u8>>,
}

/// Creates a new Flow already claimed by `input.worker` without allocating a
/// `CommittedCommand` or `HistoryEntry`.
///
/// # Errors
/// Returns the exact [`DomainError`] [`super::reduce_public`] returns for
/// `Operation::StartAndClaim`.
pub fn start_and_claim_direct(
    input: DirectStartAndClaim<'_>,
) -> Result<WorkflowRecord, DomainError> {
    preflight_id_now(input.id.as_bytes(), input.now)?;
    require_nonempty(input.workflow_type, InputField::Type)?;
    if input.workflow_type == b"__ferricstore_schedule" {
        return Err(DomainError::ReservedType);
    }
    require_nonempty(input.state, InputField::State)?;
    if input.state == b"running" {
        return Err(DomainError::RunningTransition);
    }
    if terminal_state(input.state) {
        return Err(DomainError::TerminalTransition);
    }
    require_nonempty(input.worker, InputField::Worker)?;
    let deadline = lease_deadline(input.now, input.lease_ms)?;
    let fence = Fence::new(1);
    let token = step_token(input.worker, input.now, fence)?;
    Ok(WorkflowRecord {
        id: input.id,
        workflow_type: SmallBytes::from_slice(input.workflow_type),
        state: SmallBytes::from_slice(b"running"),
        version: 1,
        fence,
        attempts: 1,
        created_at: input.now,
        updated_at: input.now,
        next_run_at: Some(deadline),
        run_state: Some(SmallBytes::from_slice(input.state)),
        lease: Some(Box::new(Lease {
            worker: WorkerBytes::from_slice(input.worker),
            token,
            deadline,
        })),
        payload: input.payload.map(FlowValue::Bytes),
        result: None,
        error: None,
        latest_event: LatestEvent {
            kind: EventKind::Created,
            version: 1,
            fence,
        },
    })
}

/// Mutates `record` in place for `FLOW.SIGNAL` without cloning `payload`,
/// `result`, `error`, or `lease`.
///
/// # Errors
/// Returns [`DomainError::CounterOverflow`] if the version counter overflows.
pub fn signal_in_place(
    record: &mut WorkflowRecord,
    now: TimestampMillis,
    transition_to: Option<&[u8]>,
    run_at: Option<TimestampMillis>,
) -> Result<(), DomainError> {
    let version = next_version(record)?;
    record.version = version;
    record.updated_at = now;
    let next_kind = if let Some(target) = transition_to {
        record.state.set_slice(target);
        record.next_run_at = Some(run_at.unwrap_or(now));
        record.lease = None;
        EventKind::Transitioned
    } else {
        match record.latest_event.kind {
            EventKind::Retry => EventKind::LeaseExtended,
            kind => kind,
        }
    };
    record.latest_event = LatestEvent {
        kind: next_kind,
        version,
        fence: record.fence,
    };
    Ok(())
}

/// Mutates a parent `record` in place when spawning children or settling a
/// child group, without cloning `payload`, `result`, or `error`.
///
/// # Errors
/// Returns [`DomainError::CounterOverflow`] if the version counter overflows.
pub fn parent_spawn_in_place(
    record: &mut WorkflowRecord,
    state: &[u8],
    now: TimestampMillis,
    due: Option<TimestampMillis>,
    kind: EventKind,
) -> Result<(), DomainError> {
    let version = next_version(record)?;
    record.version = version;
    record.state.set_slice(state);
    record.updated_at = TimestampMillis::new(now.get().max(record.updated_at.get()));
    record.next_run_at = due;
    record.lease = None;
    record.latest_event = LatestEvent {
        kind,
        version,
        fence: record.fence,
    };
    Ok(())
}

/// Raises a Flow's version, updates `updated_at`, and updates the latest-event
/// witness in place without cloning payload/result/error or state. When `kind`
/// is `None` (`FLOW.VALUE.PUT`), a `Retry` witness becomes `LeaseExtended` so
/// a later retry with the same fence is not treated as a duplicate.
///
/// # Errors
/// Returns [`DomainError::CounterOverflow`] if the version counter overflows.
pub fn touch_in_place(
    record: &mut WorkflowRecord,
    now: TimestampMillis,
    kind: Option<EventKind>,
) -> Result<(), DomainError> {
    let latest_kind = kind.unwrap_or_else(|| match record.latest_event_witness().0 {
        EventKind::Retry => EventKind::LeaseExtended,
        existing => existing,
    });
    let version = next_version(record)?;
    record.version = version;
    record.updated_at = TimestampMillis::new(now.get().max(record.updated_at.get()));
    record.latest_event = LatestEvent {
        kind: latest_kind,
        version,
        fence: record.fence,
    };
    Ok(())
}

#[cfg(test)]
mod tests {
    use wf_types::identity::RecordId;
    use wf_types::version::TimestampMillis;

    use crate::history::EventKind;
    use crate::workflow::admission::{AdmissionLimits, MAX_INLINE_BYTES};
    use crate::workflow::restoration::{WorkflowRecordData, restore_record};
    use crate::workflow::{
        self, CommittedCommand, Operation, StartAndClaim, direct_orch::DirectStartAndClaim,
        parent_spawn_in_place, signal_in_place, start_and_claim_direct, touch_in_place,
    };

    #[test]
    fn start_and_claim_direct_matches_reduce_public() -> Result<(), String> {
        let now = TimestampMillis::new(50_000);
        let payload = vec![b'x'; 4_096];
        let cmd = CommittedCommand {
            id: RecordId::new(b"f-sac".to_vec()).map_err(|e| e.to_string())?,
            now,
            operation: Operation::StartAndClaim(StartAndClaim {
                workflow_type: b"orders".to_vec(),
                state: b"step1".to_vec(),
                worker: b"w1".to_vec(),
                lease_ms: 30_000,
                payload: Some(payload.clone()),
            }),
        };
        let (_, write, _) = workflow::reduce_public(None, &cmd, None)
            .map_err(|e| e.to_string())?
            .into_parts();
        let expected = write.ok_or("missing write")?.record;

        let direct = start_and_claim_direct(DirectStartAndClaim {
            id: RecordId::new(b"f-sac".to_vec()).map_err(|e| e.to_string())?,
            now,
            workflow_type: b"orders",
            state: b"step1",
            worker: b"w1",
            lease_ms: 30_000,
            payload: Some(payload),
        })
        .map_err(|e| e.to_string())?;
        assert_eq!(direct, expected);
        Ok(())
    }

    #[test]
    fn signal_and_parent_spawn_in_place_match_restored_records() -> Result<(), String> {
        let now = TimestampMillis::new(10_000);
        let mut record = start_and_claim_direct(DirectStartAndClaim {
            id: RecordId::new(b"f-sig".to_vec()).map_err(|e| e.to_string())?,
            now,
            workflow_type: b"jobs",
            state: b"waiting",
            worker: b"w1",
            lease_ms: 5_000,
            payload: Some(vec![b'p'; 1_024]),
        })
        .map_err(|e| e.to_string())?;
        let limits =
            AdmissionLimits::new(MAX_INLINE_BYTES, usize::MAX, 1).map_err(|e| e.to_string())?;

        let data_of = |rec: &crate::workflow::WorkflowRecord| WorkflowRecordData {
            id: rec.id().clone(),
            workflow_type: rec.workflow_type().to_vec(),
            state: rec.state().to_vec(),
            version: rec.version(),
            fence: rec.fence(),
            attempts: rec.attempts(),
            created_at: rec.created_at(),
            updated_at: rec.updated_at(),
            next_run_at: rec.next_run_at(),
            run_state: rec.run_state().map(<[u8]>::to_vec),
            lease: rec.lease().cloned(),
            payload: rec.payload().cloned(),
            result: rec.result().cloned(),
            error: rec.error().cloned(),
            latest_kind: rec.latest_event_witness().0,
            latest_version: rec.latest_event_witness().1,
            latest_fence: rec.latest_event_witness().2,
        };

        // Passive signal keeps state and lease.
        let mut expected_data = data_of(&record);
        expected_data.version = 2;
        expected_data.updated_at = TimestampMillis::new(10_100);
        expected_data.latest_kind = EventKind::Created;
        expected_data.latest_version = 2;
        let expected_passive = restore_record(expected_data, limits).map_err(|e| e.to_string())?;
        signal_in_place(&mut record, TimestampMillis::new(10_100), None, None)
            .map_err(|e| e.to_string())?;
        assert_eq!(record, expected_passive);

        // Transitioning signal clears lease and sets state + due time.
        let mut expected_data = data_of(&record);
        expected_data.version = 3;
        expected_data.updated_at = TimestampMillis::new(10_200);
        expected_data.state = b"ready".to_vec();
        expected_data.next_run_at = Some(TimestampMillis::new(10_500));
        expected_data.lease = None;
        expected_data.latest_kind = EventKind::Transitioned;
        expected_data.latest_version = 3;
        let expected_trans = restore_record(expected_data, limits).map_err(|e| e.to_string())?;
        signal_in_place(
            &mut record,
            TimestampMillis::new(10_200),
            Some(b"ready"),
            Some(TimestampMillis::new(10_500)),
        )
        .map_err(|e| e.to_string())?;
        assert_eq!(record, expected_trans);

        // Parent spawn transition clears lease and updates version + state.
        let mut expected_data = data_of(&record);
        expected_data.version = 4;
        expected_data.updated_at = TimestampMillis::new(10_300);
        expected_data.state = b"joining".to_vec();
        expected_data.next_run_at = None;
        expected_data.latest_kind = EventKind::ChildrenSpawned;
        expected_data.latest_version = 4;
        let expected_parent = restore_record(expected_data, limits).map_err(|e| e.to_string())?;
        parent_spawn_in_place(
            &mut record,
            b"joining",
            TimestampMillis::new(10_300),
            None,
            EventKind::ChildrenSpawned,
        )
        .map_err(|e| e.to_string())?;
        assert_eq!(record, expected_parent);
        Ok(())
    }

    #[test]
    fn touch_in_place_matches_restored_record_and_rewrites_retry_witness() -> Result<(), String> {
        let now = TimestampMillis::new(10_000);
        let limits =
            AdmissionLimits::new(MAX_INLINE_BYTES, usize::MAX, 1).map_err(|e| e.to_string())?;
        let fence = wf_types::version::Fence::new(2);
        let make_retry_data =
            |version: u64, kind: EventKind| -> Result<WorkflowRecordData, String> {
                Ok(WorkflowRecordData {
                    id: RecordId::new(b"f-touch".to_vec()).map_err(|e| e.to_string())?,
                    workflow_type: b"jobs".to_vec(),
                    state: b"queued".to_vec(),
                    version,
                    fence,
                    attempts: 1,
                    created_at: now,
                    updated_at: TimestampMillis::new(10_500),
                    next_run_at: Some(TimestampMillis::new(12_000)),
                    run_state: None,
                    lease: None,
                    payload: Some(crate::workflow::FlowValue::Bytes(b"p".to_vec())),
                    result: None,
                    error: None,
                    latest_kind: kind,
                    latest_version: version,
                    latest_fence: fence,
                })
            };
        let mut touched = restore_record(make_retry_data(5, EventKind::Retry)?, limits)
            .map_err(|e| e.to_string())?;
        touch_in_place(&mut touched, TimestampMillis::new(10_400), None)
            .map_err(|e| e.to_string())?;
        let expected_touched =
            restore_record(make_retry_data(6, EventKind::LeaseExtended)?, limits)
                .map_err(|e| e.to_string())?;
        assert_eq!(touched, expected_touched);
        Ok(())
    }
}
