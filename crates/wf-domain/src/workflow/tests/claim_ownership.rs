//! Claim ownership controls; private unit fixtures certify only pure plans.

use super::{CommittedCommand, EventKind, Fence, LatestEvent, Operation, Outcome};
use super::{TestResult, TimestampMillis, WorkflowRecord, queued, reduce};
use crate::claim::Claim;
use crate::history::HistoryEntry;
use crate::lease::{Lease, LeaseToken};
use crate::workflow::FlowValue;
use wf_types::identity::RecordId;

#[test]
fn claim_and_reclaim_preserve_retained_owners_and_exact_history() -> TestResult {
    for (payload, result, error) in [
        (None, None, None),
        (Some(vec![]), Some(vec![]), Some(vec![])),
        (
            Some(vec![0, 255, 7]),
            Some(vec![255, 0, 8]),
            Some(vec![9, 0, 255]),
        ),
        (Some(vec![0, 255, 7]), None, Some(vec![])),
    ] {
        for (saved, expected_saved) in [
            (None, b"queued".as_slice()),
            (Some(vec![]), b"queued".as_slice()),
            (Some(vec![255, 0, 1]), [255, 0, 1].as_slice()),
        ] {
            for reclaim in [false, true] {
                cases::check_claim_ownership(
                    payload.as_deref(),
                    result.as_deref(),
                    error.as_deref(),
                    saved.as_deref(),
                    expected_saved,
                    reclaim,
                )?;
            }
        }
    }
    Ok(())
}

fn claim_ownership_record(
    payload: Option<&[u8]>,
    result: Option<&[u8]>,
    error: Option<&[u8]>,
    saved: Option<&[u8]>,
    reclaim: bool,
) -> Result<WorkflowRecord, Box<dyn std::error::Error>> {
    let mut record = queued()?;
    record.state = crate::value::small_bytes::SmallBytes::from_slice(if reclaim {
        b"running"
    } else {
        &[255, 0, 2]
    });
    record.version = 7;
    record.fence = Fence::new(11);
    record.attempts = 13;
    record.created_at = TimestampMillis::new(4);
    record.updated_at = TimestampMillis::new(9);
    record.next_run_at = Some(TimestampMillis::new(50));
    record.run_state = saved.map(crate::value::small_bytes::SmallBytes::from_slice);
    record.payload = payload.map(FlowValue::from);
    record.result = result.map(FlowValue::from);
    record.replace_error(error.map(FlowValue::from));
    record.latest_event = LatestEvent {
        kind: EventKind::Created,
        version: 7,
        fence: Fence::new(11),
    };
    record.lease = if reclaim {
        Some(Box::new(Lease {
            worker: vec![255; 1_024].into(),
            token: LeaseToken::new(vec![0; 128])?,
            deadline: TimestampMillis::new(50),
        }))
    } else {
        None
    };
    Ok(record)
}

#[cfg(test)]
mod cases {
    use super::{
        Claim, CommittedCommand, EventKind, Fence, FlowValue, HistoryEntry, LatestEvent, Lease,
        LeaseToken, Operation, Outcome, RecordId, TestResult, TimestampMillis, WorkflowRecord,
        claim_ownership_record, reduce,
    };

    pub(super) fn check_claim_ownership(
        payload: Option<&[u8]>,
        result: Option<&[u8]>,
        error: Option<&[u8]>,
        saved: Option<&[u8]>,
        expected_saved: &[u8],
        reclaim: bool,
    ) -> TestResult {
        let record = claim_ownership_record(payload, result, error, saved, reclaim)?;
        let before = record.clone();
        let operation = Claim {
            expected_state: record.state.to_vec(),
            worker: vec![0, 255, 3],
            token: LeaseToken::new(vec![255, 0, 4])?,
            lease_ms: 5,
        };
        let command = CommittedCommand {
            id: record.id.clone(),
            now: TimestampMillis::new(50),
            operation: if reclaim {
                Operation::Reclaim(operation)
            } else {
                Operation::Claim(operation)
            },
        };
        let expected = WorkflowRecord {
            id: RecordId::new(b"counter-boundary".to_vec())?,
            workflow_type: crate::value::small_bytes::SmallBytes::from_slice(b"type"),
            state: crate::value::small_bytes::SmallBytes::from_slice(b"running"),
            version: 8,
            fence: Fence::new(12),
            attempts: 13,
            created_at: TimestampMillis::new(4),
            updated_at: TimestampMillis::new(50),
            next_run_at: Some(TimestampMillis::new(55)),
            run_state: Some(crate::value::small_bytes::SmallBytes::from_slice(
                if reclaim {
                    expected_saved
                } else {
                    &[255, 0, 2]
                },
            )),
            lease: Some(Box::new(Lease {
                worker: vec![0, 255, 3].into(),
                token: LeaseToken::new(vec![255, 0, 4])?,
                deadline: TimestampMillis::new(55),
            })),
            payload: payload.map(FlowValue::from),
            result: result.map(FlowValue::from),
            error: error.map(FlowValue::from).map(Box::new),
            latest_event: LatestEvent {
                kind: EventKind::Claimed,
                version: 8,
                fence: Fence::new(12),
            },
        };
        let expected_history = HistoryEntry {
            event_id: "50-8".into(),
            kind: EventKind::Claimed,
            occurred_at: TimestampMillis::new(50),
            version: 8,
            fence: Fence::new(12),
            attempts: 13,
            state: b"running".to_vec(),
            next_run_at: Some(TimestampMillis::new(55)),
            lease_deadline: TimestampMillis::new(55),
            worker: Some(vec![0, 255, 3]),
            retry: None,
        };
        let plan = reduce(Some(&record), &command)?;
        assert_eq!(plan.outcome(), Outcome::Changed);
        let write = plan.write().ok_or("ownership write absent")?;
        assert_eq!(write.expected_version, Some(7));
        assert_eq!(write.record, expected);
        assert_eq!(plan.history(), Some(&expected_history));
        assert_eq!(plan, reduce(Some(&record), &command)?);
        assert_eq!(record, before);
        Ok(())
    }
}
