//! Differential tests proving `extend_lease_in_place`, `transition_in_place`,
//! and `step_continue_in_place` match [`super::reduce_public`].

use wf_types::identity::RecordId;
use wf_types::version::{Fence, TimestampMillis};

use crate::lease::{ExtendLease, LeaseGuard, LeaseToken};
use crate::workflow::{
    CommittedCommand, DirectClaim, DirectCreate, DirectExtendLease, DirectStepContinue,
    DirectTransition, Operation, Outcome, StepContinue, Transition, WorkflowRecord, claim_in_place,
    create_direct, extend_lease_in_place, reduce_public, step_continue_in_place,
    transition_in_place,
};

pub(super) type TestResult<T = ()> = Result<T, String>;

pub(super) fn make_record(id: &[u8], state: &[u8], now: u64) -> TestResult<WorkflowRecord> {
    let rid = RecordId::new(id.to_vec()).map_err(|e| format!("{e:?}"))?;
    create_direct(
        None,
        DirectCreate {
            id: rid,
            now: TimestampMillis::new(now),
            workflow_type: b"wf",
            state,
            run_at: Some(TimestampMillis::new(now)),
            payload: Some(vec![0xAB; 128]),
        },
    )
    .map_err(|e| format!("{e:?}"))
}

pub(super) fn make_claimed(id: &[u8], state: &[u8], now: u64) -> TestResult<WorkflowRecord> {
    let mut rec = make_record(id, state, now)?;
    let out = claim_in_place(
        &mut rec,
        DirectClaim {
            id,
            now: TimestampMillis::new(now + 1),
            expected_state: state,
            worker: b"worker-a",
            token: b"worker-a:101:1",
            lease_ms: 30_000,
            reclaim: false,
        },
    )
    .map_err(|e| format!("{e:?}"))?;
    if out != Outcome::Changed {
        return Err(format!("expected Changed claim, got {out:?}"));
    }
    Ok(rec)
}

pub(super) fn guard(token: &[u8], fence: u64) -> TestResult<LeaseGuard> {
    Ok(LeaseGuard {
        token: LeaseToken::new(token.to_vec()).map_err(|e| format!("{e:?}"))?,
        fence: Fence::new(fence),
    })
}

pub(super) fn cmd(id: &[u8], now: u64, operation: Operation) -> TestResult<CommittedCommand> {
    Ok(CommittedCommand {
        id: RecordId::new(id.to_vec()).map_err(|e| format!("{e:?}"))?,
        now: TimestampMillis::new(now),
        operation,
    })
}

pub(super) fn assert_same_plan(
    label: &str,
    direct: Result<(Outcome, WorkflowRecord), crate::value::DomainError>,
    reduced: Result<crate::workflow::TransitionPlan, crate::value::DomainError>,
    before: &WorkflowRecord,
) -> TestResult {
    match (direct, reduced) {
        (Ok((d_out, d_rec)), Ok(plan)) => {
            let (r_out, write, _) = plan.into_parts();
            if d_out != r_out {
                return Err(format!("{label}: outcome mismatch {d_out:?} vs {r_out:?}"));
            }
            let expected = write.map_or_else(|| before.clone(), |w| w.record);
            if d_rec != expected {
                return Err(format!("{label}: record mismatch"));
            }
            Ok(())
        }
        (Err(de), Err(re)) => {
            if de != re {
                return Err(format!("{label}: err mismatch {de:?} vs {re:?}"));
            }
            Ok(())
        }
        (d, r) => Err(format!(
            "{label}: ok/err mismatch direct={d:?} reduce={r:?}"
        )),
    }
}

struct ExtendCase<'a> {
    name: &'a str,
    id: &'a [u8],
    tok: &'a [u8],
    fence: u64,
    now: u64,
    lease_ms: u64,
}

#[test]
fn extend_lease_matches_reduce_public() -> TestResult {
    let base = make_claimed(b"f1", b"queued", 100)?;
    let cases = [
        ExtendCase {
            name: "valid",
            id: b"f1",
            tok: b"worker-a:101:1",
            fence: 1,
            now: 500,
            lease_ms: 60_000,
        },
        ExtendCase {
            name: "wrong_token",
            id: b"f1",
            tok: b"wrong",
            fence: 1,
            now: 500,
            lease_ms: 60_000,
        },
        ExtendCase {
            name: "wrong_fence",
            id: b"f1",
            tok: b"worker-a:101:1",
            fence: 2,
            now: 500,
            lease_ms: 60_000,
        },
        ExtendCase {
            name: "zero_lease",
            id: b"f1",
            tok: b"worker-a:101:1",
            fence: 1,
            now: 500,
            lease_ms: 0,
        },
        ExtendCase {
            name: "wrong_id",
            id: b"other",
            tok: b"worker-a:101:1",
            fence: 1,
            now: 500,
            lease_ms: 60_000,
        },
    ];
    for c in cases {
        let mut d_rec = base.clone();
        let direct = extend_lease_in_place(
            &mut d_rec,
            DirectExtendLease {
                id: c.id,
                now: TimestampMillis::new(c.now),
                token: c.tok,
                fence: Fence::new(c.fence),
                lease_ms: c.lease_ms,
            },
        )
        .map(|o| (o, d_rec));
        let op = Operation::ExtendLease(ExtendLease {
            guard: guard(c.tok, c.fence)?,
            lease_ms: c.lease_ms,
        });
        let reduced = reduce_public(Some(&base), &cmd(c.id, c.now, op)?, None);
        assert_same_plan(c.name, direct, reduced, &base)?;
    }
    Ok(())
}

struct TransitionCase<'a> {
    name: &'a str,
    base: &'a WorkflowRecord,
    from: &'a [u8],
    to: &'a [u8],
    fence: u64,
    tok: Option<&'a [u8]>,
    run_at: Option<u64>,
}

fn check_transition(c: &TransitionCase<'_>) -> TestResult {
    let mut d_rec = c.base.clone();
    let direct = transition_in_place(
        &mut d_rec,
        DirectTransition {
            id: b"f2",
            now: TimestampMillis::new(300),
            from: c.from,
            to: c.to,
            fence: Fence::new(c.fence),
            token: c.tok,
            run_at: c.run_at.map(TimestampMillis::new),
        },
    )
    .map(|o| (o, d_rec));
    let op = Operation::Transition(Transition {
        from: c.from.to_vec(),
        to: c.to.to_vec(),
        fence: Fence::new(c.fence),
        lease_token: c
            .tok
            .map(|t| LeaseToken::new(t.to_vec()).map_err(|e| format!("{e:?}")))
            .transpose()?,
        run_at: c.run_at.map(TimestampMillis::new),
        payload: None,
    });
    let reduced = reduce_public(Some(c.base), &cmd(b"f2", 300, op)?, None);
    assert_same_plan(c.name, direct, reduced, c.base)
}

fn tc<'a>(
    name: &'a str,
    base: &'a WorkflowRecord,
    from: &'a [u8],
    to: &'a [u8],
    fence: u64,
    tok: Option<&'a [u8]>,
    run_at: Option<u64>,
) -> TransitionCase<'a> {
    TransitionCase {
        name,
        base,
        from,
        to,
        fence,
        tok,
        run_at,
    }
}

#[test]
fn transition_matches_reduce_public_across_changed_noop_and_errors() -> TestResult {
    let claimed = make_claimed(b"f2", b"stage1", 100)?;
    let mut tr = claimed.clone();
    transition_in_place(
        &mut tr,
        DirectTransition {
            id: b"f2",
            now: TimestampMillis::new(200),
            from: b"running",
            to: b"stage2",
            fence: Fence::new(1),
            token: Some(b"worker-a:101:1"),
            run_at: Some(TimestampMillis::new(250)),
        },
    )
    .map_err(|e| format!("{e:?}"))?;
    let tok = Some(b"worker-a:101:1".as_slice());
    let cases = [
        tc(
            "valid_running",
            &claimed,
            b"running",
            b"stage2",
            1,
            tok,
            Some(250),
        ),
        tc(
            "valid_default",
            &claimed,
            b"running",
            b"stage2",
            1,
            tok,
            None,
        ),
        tc("legacy_noop", &tr, b"running", b"stage2", 1, tok, Some(250)),
        tc("unleased_valid", &tr, b"stage2", b"stage3", 1, None, None),
        tc("wrong_from", &claimed, b"stage1", b"stage2", 1, tok, None),
        tc("to_running", &claimed, b"running", b"running", 1, tok, None),
        tc(
            "to_terminal",
            &claimed,
            b"running",
            b"completed",
            1,
            tok,
            None,
        ),
        tc(
            "stale_token",
            &claimed,
            b"running",
            b"stage2",
            1,
            Some(b"other"),
            None,
        ),
        tc(
            "missing_token",
            &claimed,
            b"running",
            b"stage2",
            1,
            None,
            None,
        ),
        tc("stale_fence", &claimed, b"running", b"stage2", 9, tok, None),
    ];
    for c in &cases {
        check_transition(c)?;
    }
    Ok(())
}

struct StepCase<'a> {
    name: &'a str,
    from: &'a [u8],
    to: &'a [u8],
    worker: Option<&'a [u8]>,
}

#[test]
fn step_continue_matches_reduce_public() -> TestResult {
    let base = make_claimed(b"f6", b"step1", 100)?;
    let cases = [
        StepCase {
            name: "valid",
            from: b"step1",
            to: b"step2",
            worker: Some(b"worker-a"),
        },
        StepCase {
            name: "no_worker",
            from: b"step1",
            to: b"step2",
            worker: None,
        },
        StepCase {
            name: "wrong_from",
            from: b"other",
            to: b"step2",
            worker: None,
        },
        StepCase {
            name: "wrong_worker",
            from: b"step1",
            to: b"step2",
            worker: Some(b"worker-b"),
        },
        StepCase {
            name: "to_terminal",
            from: b"step1",
            to: b"completed",
            worker: None,
        },
        StepCase {
            name: "to_running",
            from: b"step1",
            to: b"running",
            worker: None,
        },
    ];
    for c in cases {
        let mut d_rec = base.clone();
        let direct = step_continue_in_place(
            &mut d_rec,
            DirectStepContinue {
                id: b"f6",
                now: TimestampMillis::new(400),
                from: c.from,
                to: c.to,
                token: b"worker-a:101:1",
                fence: Fence::new(1),
                lease_ms: 60_000,
                worker: c.worker,
            },
        )
        .map(|o| (o, d_rec));
        let op = Operation::StepContinue(StepContinue {
            guard: guard(b"worker-a:101:1", 1)?,
            from: c.from.to_vec(),
            to: c.to.to_vec(),
            worker: c.worker.map(<[u8]>::to_vec),
            lease_ms: 60_000,
            payload: None,
        });
        let reduced = reduce_public(Some(&base), &cmd(b"f6", 400, op)?, None);
        assert_same_plan(c.name, direct, reduced, &base)?;
    }
    Ok(())
}
