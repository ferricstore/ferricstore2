//! Claims, reclaims, completions and failures changed in place decide
//! exactly as [`reduce`] does, and leave a refused or unchanged record as it
//! was (ADR-015).

use super::super::*;
use super::{InPlaceDecision, decide_in_place};
use crate::claim::Claim;
use crate::lease::{LeaseGuard, LeaseToken};
use crate::workflow::FlowValue;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn command(id: &[u8], now: u64, operation: Operation) -> Result<CommittedCommand, DomainError> {
    Ok(CommittedCommand {
        id: RecordId::new(id.to_vec()).map_err(|_| DomainError::NotFound)?,
        now: TimestampMillis::new(now),
        operation,
    })
}

fn changed(plan: TransitionPlan) -> Result<WorkflowRecord, Box<dyn std::error::Error>> {
    let (_, write, _) = plan.into_parts();
    Ok(write.ok_or("no write")?.record)
}

fn queued(
    run_at: Option<u64>,
    payload: Option<&[u8]>,
) -> Result<WorkflowRecord, Box<dyn std::error::Error>> {
    let create = Operation::Create(Create {
        workflow_type: b"jobs".to_vec(),
        state: b"queued".to_vec(),
        run_at: run_at.map(TimestampMillis::new),
        payload: payload.map(<[u8]>::to_vec),
    });
    changed(reduce(None, &command(b"flow", 0, create)?)?)
}

fn claim(
    expected: &[u8],
    now: u64,
    lease_ms: u64,
    reclaim: bool,
) -> Result<CommittedCommand, DomainError> {
    let claim = Claim {
        expected_state: expected.to_vec(),
        worker: b"worker".to_vec(),
        token: LeaseToken::new(b"token".to_vec()).map_err(|_| DomainError::StaleLease)?,
        lease_ms,
    };
    let operation = if reclaim {
        Operation::Reclaim(claim)
    } else {
        Operation::Claim(claim)
    };
    command(b"flow", now, operation)
}

fn finish(
    record: &WorkflowRecord,
    token: &[u8],
    fail: bool,
) -> Result<CommittedCommand, DomainError> {
    let terminal = Terminal {
        guard: LeaseGuard {
            token: LeaseToken::new(token.to_vec()).map_err(|_| DomainError::StaleLease)?,
            fence: record.fence(),
        },
        payload: None,
        value: Some(b"value".to_vec()),
    };
    let operation = if fail {
        Operation::Fail(terminal)
    } else {
        Operation::Complete(terminal)
    };
    command(b"flow", 3, operation)
}

/// Decides `command` against `record` both ways; an error names how they
/// differ.
fn same_as_reduce(record: &WorkflowRecord, command: &CommittedCommand) -> TestResult {
    let reduced = reduce(Some(record), command).map(TransitionPlan::into_parts);
    let decided = decide_in_place(record, command);
    let same = match (&reduced, decided) {
        (Err(by_reduce), Err(in_place)) => *by_reduce == in_place,
        (Ok((outcome, None, _)), Ok(InPlaceDecision::Keep(kept))) => *outcome == kept,
        (Ok((Outcome::Changed, Some(write), _)), Ok(InPlaceDecision::Change(change))) => {
            let mut in_place = record.clone();
            change.apply(&mut in_place, command);
            in_place == write.record
        }
        _ => false,
    };
    if same {
        Ok(())
    } else {
        Err(format!("in place differs from reduce: {reduced:?} for {command:?}").into())
    }
}

#[test]
fn claims_and_completions_in_place_decide_as_reduce_does() -> TestResult {
    let queued_now = queued(None, Some(b"payload"))?;
    let later = queued(Some(100), None)?;
    let running = changed(reduce(Some(&queued_now), &claim(b"queued", 0, 1, false)?)?)?;
    let completed = changed(reduce(Some(&running), &finish(&running, b"token", false)?)?)?;
    let cases = [
        (&queued_now, claim(b"queued", 0, 1, false)?),
        (&queued_now, claim(b"other", 0, 1, false)?),
        (&queued_now, claim(b"queued", 0, 0, false)?),
        (&later, claim(b"queued", 0, 1, false)?),
        (&running, claim(b"running", 5, 1, true)?),
        (&running, claim(b"running", 5, 1, false)?),
        (&running, claim(b"queued", 5, 1, true)?),
        (&running, finish(&running, b"token", false)?),
        (&running, finish(&running, b"token", true)?),
        (&running, finish(&running, b"other", false)?),
        (&completed, finish(&completed, b"token", false)?),
        (&completed, finish(&completed, b"token", true)?),
        (&queued_now, finish(&queued_now, b"token", false)?),
        (
            &queued_now,
            command(b"other", 0, claim(b"queued", 0, 1, false)?.operation)?,
        ),
        (
            &queued_now,
            command(b"flow", u64::MAX, claim(b"queued", 0, 1, false)?.operation)?,
        ),
    ];
    for (record, command) in &cases {
        same_as_reduce(record, command)?;
    }
    Ok(())
}

/// Only claims, reclaims, completions and failures are changed in place.
#[test]
fn other_commands_are_decided_by_reduce() -> TestResult {
    let record = queued(None, None)?;
    let transition = Operation::Transition(Transition {
        from: b"queued".to_vec(),
        to: b"next".to_vec(),
        fence: record.fence(),
        lease_token: None,
        run_at: None,
        payload: None,
    });
    assert!(matches!(
        decide_in_place(&record, &command(b"flow", 1, transition)?),
        Ok(InPlaceDecision::Elsewhere)
    ));
    Ok(())
}

/// A completion in place moves no field: the record keeps its own id and
/// payload buffers (the copy `reduce` makes was 7% of a shard's busy CPU).
#[test]
fn a_completion_in_place_keeps_the_record_s_own_buffers() -> TestResult {
    let queued_now = queued(None, Some(b"payload"))?;
    let mut record = changed(reduce(Some(&queued_now), &claim(b"queued", 0, 1, false)?)?)?;
    let id = record.id().as_bytes().as_ptr();
    let payload = record
        .payload()
        .and_then(FlowValue::bytes)
        .map(<[u8]>::as_ptr);
    let command = finish(&record, b"token", false)?;
    let InPlaceDecision::Change(change) = decide_in_place(&record, &command)? else {
        return Err("the completion changes nothing".into());
    };
    change.apply(&mut record, &command);
    assert_eq!(record.state(), b"completed");
    assert!(std::ptr::eq(record.id().as_bytes().as_ptr(), id));
    assert_eq!(
        record
            .payload()
            .and_then(FlowValue::bytes)
            .map(<[u8]>::as_ptr),
        payload
    );
    Ok(())
}

#[test]
fn claim_in_place_fits_long_sdk_worker_and_token_inline_and_matches_reduce() -> TestResult {
    let worker_bytes = b"py-sdk-bench-0123456789abcdef0123456789abcdef:worker:15";
    let token_bytes = b"py-sdk-bench-0123456789abcdef0123456789abcdef:worker:15:1765320000000:1";
    let mut record = queued(None, None)?;
    let expected = changed(reduce(
        Some(&record),
        &CommittedCommand {
            id: RecordId::new(b"flow".to_vec())?,
            now: TimestampMillis::new(20),
            operation: Operation::Claim(Claim {
                expected_state: b"queued".to_vec(),
                worker: worker_bytes.to_vec(),
                token: LeaseToken::from_slice(token_bytes)?,
                lease_ms: 50,
            }),
        },
    )?)?;
    assert_eq!(
        super::super::claim_in_place(
            &mut record,
            super::super::DirectClaim {
                id: b"flow",
                now: TimestampMillis::new(20),
                expected_state: b"queued",
                worker: worker_bytes,
                token: token_bytes,
                lease_ms: 50,
                reclaim: false,
            }
        )?,
        Outcome::Changed
    );
    assert_eq!(record, expected);
    Ok(())
}

#[test]
fn claim_in_place_reclaim_reuses_existing_lease_box() -> TestResult {
    let mut record = queued(None, None)?;
    assert_eq!(
        super::super::claim_in_place(
            &mut record,
            super::super::DirectClaim {
                id: b"flow",
                now: TimestampMillis::new(20),
                expected_state: b"queued",
                worker: b"w1",
                token: b"tok-1",
                lease_ms: 50,
                reclaim: false,
            }
        )?,
        Outcome::Changed
    );
    let before = std::ptr::from_ref(record.lease().ok_or("lease after claim")?).addr();
    assert_eq!(
        super::super::claim_in_place(
            &mut record,
            super::super::DirectClaim {
                id: b"flow",
                now: TimestampMillis::new(80),
                expected_state: b"running",
                worker: b"w2",
                token: b"tok-2",
                lease_ms: 50,
                reclaim: true,
            }
        )?,
        Outcome::Changed
    );
    let after = std::ptr::from_ref(record.lease().ok_or("lease after reclaim")?).addr();
    assert_eq!(
        after, before,
        "reclaim should overwrite existing Box<Lease> in place"
    );
    Ok(())
}
