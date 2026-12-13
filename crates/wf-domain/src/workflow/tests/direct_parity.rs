//! The fast path's direct create, claim and complete decide exactly as the
//! reducer does: the same refusal, outcome and resulting record, over a
//! matrix of records and inputs.

use super::{CommittedCommand, Create, Fence, Operation, Outcome, Terminal};
use super::{DirectClaim, DirectComplete, DirectCreate, claim_in_place, complete_in_place};
use super::{TestResult, TimestampMillis, WorkflowRecord, create_direct, queued, reduce};
use crate::claim::Claim;
use crate::lease::{Lease, LeaseGuard, LeaseToken};
use crate::value::small_bytes::SmallBytes;
use crate::workflow::{FlowValue, MAX_EXACT_MILLIS};
use wf_types::identity::RecordId;

type Fixture = Result<WorkflowRecord, Box<dyn std::error::Error>>;

/// Records in every shape a claim or completion meets.
fn records() -> Result<Vec<WorkflowRecord>, Box<dyn std::error::Error>> {
    let lease = |token: &[u8], deadline| -> Result<Lease, Box<dyn std::error::Error>> {
        Ok(Lease {
            worker: b"w".into(),
            token: LeaseToken::new(token.to_vec())?,
            deadline: TimestampMillis::new(deadline),
        })
    };
    let with = |change: &dyn Fn(&mut WorkflowRecord) -> TestResult| -> Fixture {
        let mut record = queued()?;
        change(&mut record)?;
        Ok(record)
    };
    Ok(vec![
        queued()?,
        with(&|record| {
            record.next_run_at = Some(TimestampMillis::new(500));
            Ok(())
        })?,
        with(&|record| {
            record.next_run_at = None;
            Ok(())
        })?,
        with(&|record| {
            record.state = SmallBytes::from_slice(b"running");
            record.run_state = Some(SmallBytes::from_slice(b"queued"));
            record.lease = Some(Box::new(lease(b"tok", 5)?));
            record.fence = Fence::new(3);
            record.next_run_at = Some(TimestampMillis::new(5));
            record.payload = Some(FlowValue::Bytes(vec![1, 2]));
            Ok(())
        })?,
        with(&|record| {
            record.state = SmallBytes::from_slice(b"running");
            record.run_state = None;
            record.lease = Some(Box::new(lease(b"tok", 5)?));
            record.next_run_at = Some(TimestampMillis::new(5));
            Ok(())
        })?,
        with(&|record| {
            record.state = SmallBytes::from_slice(b"running");
            record.run_state = Some(SmallBytes::from_slice(b""));
            record.lease = Some(Box::new(lease(b"tok", 5)?));
            record.attempts = 2;
            record.next_run_at = Some(TimestampMillis::new(5));
            Ok(())
        })?,
        with(&|record| {
            record.state = SmallBytes::from_slice(b"running");
            record.lease = None;
            Ok(())
        })?,
        with(&|record| {
            record.lease = Some(Box::new(lease(b"tok", 5)?));
            Ok(())
        })?,
        with(&|record| {
            record.state = SmallBytes::from_slice(b"completed");
            record.fence = Fence::new(3);
            record.next_run_at = None;
            Ok(())
        })?,
        with(&|record| {
            record.state = SmallBytes::from_slice(b"failed");
            Ok(())
        })?,
        with(&|record| {
            record.state = SmallBytes::from_slice(b"cancelled");
            Ok(())
        })?,
        with(&|record| {
            record.version = u64::MAX;
            Ok(())
        })?,
        with(&|record| {
            record.fence = Fence::new(u64::MAX);
            Ok(())
        })?,
    ])
}

/// Tallies of compared cases: changed, repeated, skipped, refused.
#[derive(Debug, Default)]
struct Seen([usize; 4]);

impl Seen {
    fn add(&mut self, kind: usize) {
        if let Some(count) = self.0.get_mut(kind) {
            *count = count.saturating_add(1);
        }
    }

    fn has(&self, kinds: &[usize]) -> bool {
        kinds
            .iter()
            .all(|kind| self.0.get(*kind).is_some_and(|count| *count > 0))
    }
}

const CHANGED: usize = 0;
const REPEATED: usize = 1;
const SKIPPED: usize = 2;
const REFUSED: usize = 3;

const IDS: [&[u8]; 3] = [b"counter-boundary", b"other", b"__ferricstore_schedule__:x"];

/// Runs `direct` on a copy of `record` and checks it decided as the
/// reducer does, and left the record the reducer writes (a refusal leaves it
/// unchanged); the error names the first difference.
fn same(
    record: &WorkflowRecord,
    command: &CommittedCommand,
    direct: impl FnOnce(&mut WorkflowRecord) -> Result<Outcome, crate::value::DomainError>,
    seen: &mut Seen,
) -> Result<(), String> {
    let mut changed = record.clone();
    let decided = direct(&mut changed);
    let (wanted, expected) = match reduce(Some(record), command) {
        Err(error) => {
            seen.add(REFUSED);
            (Err(error), record.clone())
        }
        Ok(plan) => {
            let (outcome, write, _) = plan.into_parts();
            seen.add(match outcome {
                Outcome::Changed => CHANGED,
                Outcome::LegacyNoop => REPEATED,
                Outcome::NotEligible => SKIPPED,
            });
            let expected = write.map_or_else(|| record.clone(), |write| write.record);
            (Ok(outcome), expected)
        }
    };
    if decided != wanted {
        return Err(format!(
            "{command:?} on {record:?}: decided {decided:?}, the reducer {wanted:?}"
        ));
    }
    if changed != expected {
        return Err(format!(
            "{command:?} on {record:?}: left {changed:?}, the reducer {expected:?}"
        ));
    }
    Ok(())
}

/// One claim's inputs: id, expected state, worker, lease, now, reclaim.
type ClaimCase = (&'static [u8], &'static [u8], &'static [u8], u64, u64, bool);

fn claim_cases() -> Vec<ClaimCase> {
    let shapes: [(&[u8], &[u8], u64); 7] = [
        (b"queued", b"w2", 30),
        (b"running", b"w2", 30),
        (b"other", b"w2", 30),
        (b"", b"w2", 30),
        (b"queued", b"", 30),
        (b"queued", b"w2", 0),
        (b"queued", b"w2", u64::MAX),
    ];
    let nows = [0, 5, 10, 600, MAX_EXACT_MILLIS, MAX_EXACT_MILLIS + 1];
    let mut cases = Vec::new();
    for id in IDS {
        for (expected, worker, lease_ms) in shapes {
            for now in nows {
                cases.push((id, expected, worker, lease_ms, now, false));
                cases.push((id, expected, worker, lease_ms, now, true));
            }
        }
    }
    cases
}

#[test]
fn a_direct_claim_decides_as_the_reducer_does() -> TestResult {
    let mut seen = Seen::default();
    for record in records()? {
        for (id, expected, worker, lease_ms, now, reclaim) in claim_cases() {
            let claim = Claim {
                expected_state: expected.to_vec(),
                worker: worker.to_vec(),
                token: LeaseToken::new(b"new".to_vec())?,
                lease_ms,
            };
            let command = CommittedCommand {
                id: RecordId::new(id.to_vec())?,
                now: TimestampMillis::new(now),
                operation: if reclaim {
                    Operation::Reclaim(claim)
                } else {
                    Operation::Claim(claim)
                },
            };
            let input = DirectClaim {
                id,
                now: TimestampMillis::new(now),
                expected_state: expected,
                worker,
                token: b"new",
                lease_ms,
                reclaim,
            };
            same(
                &record,
                &command,
                |changed| claim_in_place(changed, input),
                &mut seen,
            )?;
        }
    }
    assert!(seen.has(&[CHANGED, SKIPPED, REFUSED]), "{seen:?}");
    Ok(())
}

/// One completion's inputs: id, token, fence, result, now.
type CompleteCase = (&'static [u8], &'static [u8], u64, Option<Vec<u8>>, u64);

fn complete_cases() -> Vec<CompleteCase> {
    let guards: [(&[u8], u64); 5] = [
        (b"tok", 3),
        (b"tok", 0),
        (b"tok", 4),
        (b"bad", 3),
        (b"tok", MAX_EXACT_MILLIS + 1),
    ];
    let mut tails = Vec::new();
    for result in [None, Some(vec![]), Some(vec![9, 0, 255])] {
        tails.push((result.clone(), 6));
        tails.push((result, MAX_EXACT_MILLIS + 1));
    }
    let mut cases = Vec::new();
    for id in IDS {
        for (token, fence) in guards {
            for (result, now) in &tails {
                cases.push((id, token, fence, result.clone(), *now));
            }
        }
    }
    cases
}

#[test]
fn a_direct_completion_decides_as_the_reducer_does() -> TestResult {
    let mut seen = Seen::default();
    for record in records()? {
        for (id, token, fence, result, now) in complete_cases() {
            let command = CommittedCommand {
                id: RecordId::new(id.to_vec())?,
                now: TimestampMillis::new(now),
                operation: Operation::Complete(Terminal {
                    guard: LeaseGuard {
                        token: LeaseToken::new(token.to_vec())?,
                        fence: Fence::new(fence),
                    },
                    payload: None,
                    value: result.clone(),
                }),
            };
            let input = DirectComplete {
                id,
                now: TimestampMillis::new(now),
                token,
                fence: Fence::new(fence),
                result,
            };
            same(
                &record,
                &command,
                |changed| complete_in_place(changed, input),
                &mut seen,
            )?;
        }
    }
    assert!(seen.has(&[CHANGED, REPEATED, REFUSED]), "{seen:?}");
    Ok(())
}

/// One create's inputs: id, type, state, run at, now, payload.
type CreateCase = (
    &'static [u8],
    &'static [u8],
    &'static [u8],
    Option<u64>,
    u64,
    Option<Vec<u8>>,
);

fn create_cases() -> Vec<CreateCase> {
    let shapes: [(&[u8], &[u8]); 6] = [
        (b"type", b"queued"),
        (b"", b"queued"),
        (b"__ferricstore_schedule", b"queued"),
        (b"type", b""),
        (b"type", b"running"),
        (b"type", b"completed"),
    ];
    let ids: [&[u8]; 3] = [b"counter-boundary", b"fresh", b"__ferricstore_schedule__:x"];
    let mut tails = Vec::new();
    for run_at in [None, Some(7), Some(MAX_EXACT_MILLIS + 1)] {
        for now in [3, MAX_EXACT_MILLIS + 1] {
            for payload in [None, Some(vec![]), Some(vec![1])] {
                tails.push((run_at, now, payload));
            }
        }
    }
    let mut cases = Vec::new();
    for id in ids {
        for (flow_type, state) in shapes {
            for (run_at, now, payload) in &tails {
                cases.push((id, flow_type, state, *run_at, *now, payload.clone()));
            }
        }
    }
    cases
}

#[test]
fn a_direct_create_decides_as_the_reducer_does() -> TestResult {
    let existing = queued()?;
    let mut created = 0_usize;
    for current in [None, Some(&existing)] {
        for (id, flow_type, state, run_at, now, payload) in create_cases() {
            let command = CommittedCommand {
                id: RecordId::new(id.to_vec())?,
                now: TimestampMillis::new(now),
                operation: Operation::Create(Create {
                    workflow_type: flow_type.to_vec(),
                    state: state.to_vec(),
                    run_at: run_at.map(TimestampMillis::new),
                    payload: payload.clone(),
                }),
            };
            let input = DirectCreate {
                id: RecordId::new(id.to_vec())?,
                now: TimestampMillis::new(now),
                workflow_type: flow_type,
                state,
                run_at: run_at.map(TimestampMillis::new),
                payload,
            };
            let expected =
                reduce(current, &command).map(|plan| plan.into_parts().1.map(|write| write.record));
            let decided = create_direct(current, input);
            if decided.is_ok() {
                created = created.saturating_add(1);
            }
            assert_eq!(decided.map(Some), expected, "{command:?} on {current:?}");
        }
    }
    assert!(created > 0);
    Ok(())
}
