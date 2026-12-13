//! Differential tests proving `fail_in_place`, `cancel_in_place`, and
//! `retry_in_place` match [`super::super::reduce_public`].

use wf_types::version::{Fence, TimestampMillis};

use crate::lease::LeaseToken;
use crate::policy::RetryOverride;
use crate::retry::{JitterSample, PolicyRetry};
use crate::workflow::direct_lifecycle_tests::{
    TestResult, assert_same_plan, cmd, guard, make_claimed, make_record,
};
use crate::workflow::{
    Cancel, DirectCancel, DirectClaim, DirectComplete, DirectFail, DirectRetry, DirectRetryOutcome,
    FlowValue, Operation, Outcome, Terminal, WorkflowRecord, cancel_in_place, claim_in_place,
    complete_in_place, fail_in_place, reduce_public, retry_in_place,
};

struct FailCase<'a> {
    name: &'a str,
    base: &'a WorkflowRecord,
    tok: &'a [u8],
    fence: u64,
    err: Option<&'a [u8]>,
}

#[test]
fn fail_matches_reduce_public() -> TestResult {
    let claimed = make_claimed(b"f3", b"queued", 100)?;
    let mut failed = claimed.clone();
    let (out, prev) = fail_in_place(
        &mut failed,
        DirectFail {
            id: b"f3",
            now: TimestampMillis::new(200),
            token: b"worker-a:101:1",
            fence: Fence::new(1),
            error: Some(b"boom".to_vec()),
        },
    )
    .map_err(|e| format!("{e:?}"))?;
    assert_eq!(out, Outcome::Changed);
    assert!(prev.is_none());

    let cases = [
        FailCase {
            name: "with_err",
            base: &claimed,
            tok: b"worker-a:101:1",
            fence: 1,
            err: Some(b"boom"),
        },
        FailCase {
            name: "no_err",
            base: &claimed,
            tok: b"worker-a:101:1",
            fence: 1,
            err: None,
        },
        FailCase {
            name: "noop",
            base: &failed,
            tok: b"worker-a:101:1",
            fence: 1,
            err: Some(b"b2"),
        },
        FailCase {
            name: "stale",
            base: &claimed,
            tok: b"wrong",
            fence: 1,
            err: None,
        },
    ];
    for c in cases {
        let mut d_rec = c.base.clone();
        let direct = fail_in_place(
            &mut d_rec,
            DirectFail {
                id: b"f3",
                now: TimestampMillis::new(200),
                token: c.tok,
                fence: Fence::new(c.fence),
                error: c.err.map(<[u8]>::to_vec),
            },
        )
        .map(|(o, _)| (o, d_rec));
        let op = Operation::Fail(Terminal {
            guard: guard(c.tok, c.fence)?,
            payload: None,
            value: c.err.map(<[u8]>::to_vec),
        });
        let reduced = reduce_public(Some(c.base), &cmd(b"f3", 200, op)?, None);
        assert_same_plan(c.name, direct, reduced, c.base)?;
    }
    Ok(())
}

struct CancelCase<'a> {
    name: &'a str,
    base: &'a WorkflowRecord,
    fence: u64,
    tok: Option<&'a [u8]>,
    reason: Option<&'a [u8]>,
}

#[test]
fn cancel_matches_reduce_public() -> TestResult {
    let queued = make_record(b"f4", b"queued", 100)?;
    let claimed = make_claimed(b"f3", b"queued", 100)?;
    let mut failed = claimed.clone();
    fail_in_place(
        &mut failed,
        DirectFail {
            id: b"f3",
            now: TimestampMillis::new(200),
            token: b"worker-a:101:1",
            fence: Fence::new(1),
            error: None,
        },
    )
    .map_err(|e| format!("{e:?}"))?;

    let cases = [
        CancelCase {
            name: "queued",
            base: &queued,
            fence: 0,
            tok: None,
            reason: Some(b"stop"),
        },
        CancelCase {
            name: "running",
            base: &claimed,
            fence: 1,
            tok: Some(b"worker-a:101:1"),
            reason: None,
        },
        CancelCase {
            name: "terminal",
            base: &failed,
            fence: 1,
            tok: None,
            reason: None,
        },
        CancelCase {
            name: "stale",
            base: &queued,
            fence: 5,
            tok: None,
            reason: None,
        },
    ];
    for c in cases {
        let id = c.base.id().as_bytes();
        let mut d_rec = c.base.clone();
        let direct = cancel_in_place(
            &mut d_rec,
            DirectCancel {
                id,
                now: TimestampMillis::new(250),
                fence: Fence::new(c.fence),
                token: c.tok,
                expected_state: None,
                expected_version: None,
                reason: c.reason.map(<[u8]>::to_vec),
            },
        )
        .map(|(o, _)| (o, d_rec));
        let op = Operation::Cancel(Cancel {
            fence: Fence::new(c.fence),
            lease_token: c
                .tok
                .map(|t| LeaseToken::new(t.to_vec()).map_err(|e| format!("{e:?}")))
                .transpose()?,
            expected_state: None,
            expected_version: None,
            error: c.reason.map(<[u8]>::to_vec),
        });
        let reduced = reduce_public(Some(c.base), &cmd(id, 250, op)?, None);
        assert_same_plan(c.name, direct, reduced, c.base)?;
    }
    Ok(())
}

#[test]
fn retry_matches_reduce_public_and_replays_identically() -> TestResult {
    let mut rec = make_claimed(b"f5", b"work", 100)?;
    for attempt in 1_u64..=4 {
        let before = rec.clone();
        let now = 200 + attempt * 100;
        let tok = before
            .lease()
            .ok_or("missing lease")?
            .token
            .as_bytes()
            .to_vec();
        let fence = before.fence().get();
        let explicit = (attempt == 1).then_some(TimestampMillis::new(now + 50));
        let mut d_rec = before.clone();
        let err_bytes = Some(format!("err-{attempt}").into_bytes());
        let res = retry_in_place(
            &mut d_rec,
            DirectRetry {
                id: b"f5",
                now: TimestampMillis::new(now),
                token: &tok,
                fence: Fence::new(fence),
                explicit_run_at: explicit,
                committed_run_at: None,
                error: err_bytes.clone(),
            },
        )
        .map_err(|e| format!("{e:?}"))?;
        if attempt == 4 {
            assert!(matches!(res, DirectRetryOutcome::Exhausted));
            assert_eq!(d_rec, before);
            break;
        }
        let DirectRetryOutcome::Scheduled {
            run_at,
            run_state,
            replaced_error,
        } = res
        else {
            return Err(format!("attempt {attempt}: expected Scheduled"));
        };
        assert_eq!(run_state.as_slice(), b"work");
        assert_eq!(replaced_error.is_some(), attempt > 1);
        let op = Operation::RetryWithPolicy(PolicyRetry {
            guard: guard(&tok, fence)?,
            run_at: explicit,
            policy_override: RetryOverride::default(),
            jitter: JitterSample::new(0),
            payload: None,
            error: err_bytes.clone(),
        });
        let reduced = reduce_public(Some(&before), &cmd(b"f5", now, op)?, None);
        assert_same_plan(
            "retry",
            Ok((Outcome::Changed, d_rec.clone())),
            reduced,
            &before,
        )?;
        let mut replay_rec = before.clone();
        let replay = retry_in_place(
            &mut replay_rec,
            DirectRetry {
                id: b"f5",
                now: TimestampMillis::new(now),
                token: &tok,
                fence: Fence::new(fence),
                explicit_run_at: None,
                committed_run_at: Some(run_at),
                error: err_bytes,
            },
        )
        .map_err(|e| format!("{e:?}"))?;
        assert!(matches!(replay, DirectRetryOutcome::Scheduled { .. }));
        assert_eq!(replay_rec, d_rec);
        let claim_now = run_at.get();
        let next_tok = format!("worker-a:{claim_now}:{}", fence + 1);
        claim_in_place(
            &mut d_rec,
            DirectClaim {
                id: b"f5",
                now: TimestampMillis::new(claim_now),
                expected_state: b"work",
                worker: b"worker-a",
                token: next_tok.as_bytes(),
                lease_ms: 30_000,
                reclaim: false,
            },
        )
        .map_err(|e| format!("{e:?}"))?;
        rec = d_rec;
    }
    Ok(())
}

/// Claims `rec` again once its retry is due, as a worker would.
fn reclaim(rec: &mut WorkflowRecord, now: u64) -> TestResult<Vec<u8>> {
    let token = format!("worker-a:{now}:{}", rec.fence().get() + 1).into_bytes();
    claim_in_place(
        rec,
        DirectClaim {
            id: b"f6",
            now: TimestampMillis::new(now),
            expected_state: b"work",
            worker: b"worker-a",
            token: &token,
            lease_ms: 30_000,
            reclaim: false,
        },
    )
    .map_err(|e| format!("{e:?}"))?;
    Ok(token)
}

/// A retry's error stays on the Flow when it later completes with a
/// result: a record holds both, so they cannot share one slot. Failing
/// instead replaces the error and hands the old one back.
#[test]
fn retry_error_survives_completion_so_result_and_error_coexist() -> TestResult {
    let mut rec = make_claimed(b"f6", b"work", 100)?;
    let first = rec
        .lease()
        .ok_or("missing lease")?
        .token
        .as_bytes()
        .to_vec();
    let fence = rec.fence();
    let retried = retry_in_place(
        &mut rec,
        DirectRetry {
            id: b"f6",
            now: TimestampMillis::new(200),
            token: &first,
            fence,
            explicit_run_at: Some(TimestampMillis::new(250)),
            committed_run_at: None,
            error: Some(b"first try".to_vec()),
        },
    )
    .map_err(|e| format!("{e:?}"))?;
    let DirectRetryOutcome::Scheduled { replaced_error, .. } = retried else {
        return Err("expected Scheduled".into());
    };
    assert!(replaced_error.is_none());
    let token = reclaim(&mut rec, 250)?;
    assert_eq!(rec.error(), Some(&FlowValue::from(b"first try".to_vec())));
    assert_eq!(rec.result(), None);

    // Completing keeps the error beside the new result.
    let before = rec.clone();
    let fence = rec.fence();
    let mut done = before.clone();
    let out = complete_in_place(
        &mut done,
        DirectComplete {
            id: b"f6",
            now: TimestampMillis::new(300),
            token: &token,
            fence,
            result: Some(b"done".to_vec()),
        },
    )
    .map_err(|e| format!("{e:?}"))?;
    assert_eq!(out, Outcome::Changed);
    assert_eq!(done.result(), Some(&FlowValue::from(b"done".to_vec())));
    assert_eq!(done.error(), Some(&FlowValue::from(b"first try".to_vec())));
    assert_eq!(done.lease(), None);
    let op = Operation::Complete(Terminal {
        guard: guard(&token, fence.get())?,
        payload: None,
        value: Some(b"done".to_vec()),
    });
    let reduced = reduce_public(Some(&before), &cmd(b"f6", 300, op)?, None);
    assert_same_plan("complete", Ok((out, done)), reduced, &before)?;

    // Failing with a new error returns the old one; failing without one
    // clears it and returns nothing.
    for (new, returned, kept) in [
        (
            Some(&b"second"[..]),
            Some(&b"first try"[..]),
            Some(&b"second"[..]),
        ),
        (None, None, None),
    ] {
        let mut failed = before.clone();
        let (out, replaced) = fail_in_place(
            &mut failed,
            DirectFail {
                id: b"f6",
                now: TimestampMillis::new(300),
                token: &token,
                fence,
                error: new.map(<[u8]>::to_vec),
            },
        )
        .map_err(|e| format!("{e:?}"))?;
        assert_eq!(out, Outcome::Changed);
        assert_eq!(replaced.as_ref().and_then(FlowValue::bytes), returned);
        assert_eq!(failed.error().and_then(FlowValue::bytes), kept);
        assert_eq!(failed.result(), None);
    }
    Ok(())
}
