use std::collections::BTreeMap;
use std::sync::Arc;

use wf_application::commands::flow::Term;
use wf_application::commands::flow::history::{HistoryEvent, HistoryKind, LastLists};
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::queue::Partition;
use wf_domain::history::{EventKind, RetryHistory};
use wf_domain::policy::{Backoff, BackoffKind, RetryPolicy};
use wf_domain::retry::RetryDecision;
use wf_types::version::TimestampMillis;

use super::super::super::tally::Tally;
use super::super::History;
use super::{RecSpec, check_parity, make_record, push_both};

fn check_spill_case(
    first: &RecSpec<'_>,
    second: &RecSpec<'_>,
    second_priority: u8,
    second_meta: Option<&FlowMeta>,
    cap: u64,
    label: &str,
) -> Result<(), String> {
    let mut fast = History::default();
    let mut reference = History::default();
    let r1 = make_record(first)?;
    let r2 = make_record(second)?;
    push_both(&mut fast, &mut reference, &r1, 1, None, cap);
    push_both(
        &mut fast,
        &mut reference,
        &r2,
        second_priority,
        second_meta,
        cap,
    );
    check_parity(&fast, &reference, label)?;
    if fast.is_inline() {
        return Err(format!("{label}: expected spill to Encoded"));
    }
    Ok(())
}

fn base_spec() -> RecSpec<'static> {
    RecSpec {
        state: b"queued",
        version: 1,
        fence: 0,
        attempts: 0,
        updated_at: 10_000,
        next_run_at: Some(10_000),
        lease: None,
        payload: true,
        result: false,
        error: false,
        kind: EventKind::Created,
    }
}

#[test]
fn numeric_and_cap_spill_triggers_match_eager_reference() -> Result<(), String> {
    let base = base_spec();
    let cases: [(&str, RecSpec<'_>, u8, u64); 8] = [
        (
            "attempts-nonzero",
            RecSpec {
                attempts: 1,
                version: 2,
                ..base
            },
            1,
            1_000,
        ),
        (
            "version-gt-u16",
            RecSpec {
                version: 70_000,
                ..base
            },
            1,
            1_000,
        ),
        (
            "fence-gt-u16",
            RecSpec {
                fence: 70_000,
                version: 2,
                ..base
            },
            1,
            1_000,
        ),
        (
            "at-delta-gt-u32",
            RecSpec {
                updated_at: 10_000 + u64::from(u32::MAX) + 1,
                next_run_at: None,
                version: 2,
                ..base
            },
            1,
            1_000,
        ),
        (
            "next-run-far-past",
            RecSpec {
                updated_at: 10_000_000_000,
                next_run_at: Some(10_000_000_000 - u64::from(u32::MAX)),
                version: 2,
                ..base
            },
            1,
            1_000,
        ),
        (
            "next-delta-gt-i32",
            RecSpec {
                updated_at: 10_050,
                next_run_at: Some(10_050 + u64::try_from(i32::MAX).unwrap_or(0) + 1),
                version: 2,
                ..base
            },
            1,
            1_000,
        ),
        ("priority-change", RecSpec { version: 2, ..base }, 2, 1_000),
        ("cap-eviction", RecSpec { version: 2, ..base }, 1, 1),
    ];
    for (label, second, prio, cap) in cases {
        check_spill_case(&base, &second, prio, None, cap, label)?;
    }
    Ok(())
}

#[test]
fn meta_and_generic_push_spill_triggers_match_eager_reference() -> Result<(), String> {
    let base = base_spec();
    let meta_extras = FlowMeta {
        attributes: BTreeMap::from([(String::from("env"), Term::text("prod"))]),
        ..FlowMeta::default()
    };
    check_spill_case(
        &base,
        &RecSpec { version: 2, ..base },
        1,
        Some(&meta_extras),
        1_000,
        "meta-extras",
    )?;
    let meta_pv2 = FlowMeta {
        payload_version: 2,
        ..FlowMeta::default()
    };
    check_spill_case(
        &base,
        &RecSpec { version: 2, ..base },
        1,
        Some(&meta_pv2),
        1_000,
        "meta-ref-version-2",
    )?;

    let mut fast = History::default();
    let mut reference = History::default();
    let r1 = make_record(&base)?;
    push_both(&mut fast, &mut reference, &r1, 1, None, 1_000);
    let retry_event = HistoryEvent {
        kind: HistoryKind::Event(EventKind::Retry),
        at: 10_200,
        version: 2,
        state: b"queued".to_vec(),
        fence: 1,
        attempts: 1,
        lease: None,
        next_run_at: Some(11_200),
        priority: 1,
        refs: [Some(1), None, Some(1)],
        retry: Some(RetryHistory {
            decision: RetryDecision::Scheduled,
            run_state: b"queued".to_vec(),
            next_run_at: Some(TimestampMillis::new(11_200)),
            policy: RetryPolicy {
                max_retries: 3,
                backoff: Backoff {
                    kind: BackoffKind::Exponential,
                    base_ms: 100,
                    max_ms: 5_000,
                    jitter_pct: 10,
                },
                exhausted_to: b"failed".to_vec(),
            },
        }),
        extras: [
            None,
            None,
            None,
            Some(b"sig".to_vec().into()),
            None,
            None,
            None,
        ],
    };
    let mut tally = Tally::default();
    fast.push(&retry_event, tally.recording(1_000));
    reference.push(&retry_event, tally.recording(1_000));
    check_parity(&fast, &reference, "generic-push-after-inline")
}

fn check_sdk_inline_case(
    create_now: u64,
    run_at: Option<u64>,
    worker: &[u8],
    use_arc: bool,
    label: &str,
) -> Result<(), String> {
    let mut fast = History::default();
    let mut reference = History::default();
    let partition = Partition::Auto(7);
    let defaults = FlowMeta {
        history_max_events: 1_000,
        ..FlowMeta::default()
    };
    let create = make_record(&RecSpec {
        state: b"queued",
        version: 1,
        fence: 0,
        attempts: 0,
        updated_at: create_now,
        next_run_at: run_at,
        lease: None,
        payload: true,
        result: false,
        error: false,
        kind: EventKind::Created,
    })?;
    push_both(&mut fast, &mut reference, &create, 1, None, 1_000);
    if !fast.is_inline() {
        return Err(format!("{label}: spilled on create"));
    }
    check_parity(&fast, &reference, &format!("{label}/create"))?;

    let claim = make_record(&RecSpec {
        state: b"running",
        version: 2,
        fence: 1,
        attempts: 0,
        updated_at: create_now + 20,
        next_run_at: Some(create_now + 30_020),
        lease: Some((worker, create_now + 30_020)),
        payload: true,
        result: false,
        error: false,
        kind: EventKind::Claimed,
    })?;
    let shared: Arc<[u8]> = Arc::from(worker);
    if use_arc {
        let mut tally = Tally::default();
        fast.push_record_with_worker_arc(
            &claim,
            1,
            None,
            (&partition, &LastLists::default()),
            tally.recording(1_000),
            Some(&shared),
        );
        let event = HistoryEvent::of(&claim, 1, &defaults, (&partition, &LastLists::default()));
        reference.push(&event, tally.recording(1_000));
    } else {
        push_both(&mut fast, &mut reference, &claim, 1, None, 1_000);
    }
    if !fast.is_inline() {
        return Err(format!("{label}: spilled on claim"));
    }
    check_parity(&fast, &reference, &format!("{label}/claim"))?;

    let complete = make_record(&RecSpec {
        state: b"completed",
        version: 3,
        fence: 1,
        attempts: 0,
        updated_at: create_now + 60,
        next_run_at: None,
        lease: None,
        payload: true,
        result: true,
        error: false,
        kind: EventKind::Completed,
    })?;
    push_both(&mut fast, &mut reference, &complete, 1, None, 1_000);
    if !fast.is_inline() {
        return Err(format!("{label}: spilled on complete"));
    }
    check_parity(&fast, &reference, &format!("{label}/complete"))
}

#[test]
fn sdk_run_at_zero_past_and_55b_worker_stay_inline() -> Result<(), String> {
    let worker_55 = b"py-sdk-bench-0123456789abcdef0123456789abcdef:worker:01";
    let now = 1_765_320_000_000_u64;
    check_sdk_inline_case(now, Some(0), worker_55, false, "run-at-zero-55b")?;
    check_sdk_inline_case(now, Some(0), worker_55, true, "run-at-zero-55b-arc")?;
    check_sdk_inline_case(now, Some(now - 5_000), worker_55, true, "run-at-past-55b")?;

    // Reclaim by the same 55B worker stays inline; reclaim by another worker spills.
    let mut same_worker = History::default();
    let mut same_ref = History::default();
    let c1 = make_record(&RecSpec {
        state: b"running",
        version: 1,
        fence: 1,
        attempts: 0,
        updated_at: now,
        next_run_at: Some(now + 30_000),
        lease: Some((worker_55, now + 30_000)),
        payload: true,
        result: false,
        error: false,
        kind: EventKind::Claimed,
    })?;
    let c2 = make_record(&RecSpec {
        state: b"running",
        version: 2,
        fence: 2,
        attempts: 0,
        updated_at: now + 35_000,
        next_run_at: Some(now + 65_000),
        lease: Some((worker_55, now + 65_000)),
        payload: true,
        result: false,
        error: false,
        kind: EventKind::Claimed,
    })?;
    push_both(&mut same_worker, &mut same_ref, &c1, 1, None, 1_000);
    push_both(&mut same_worker, &mut same_ref, &c2, 1, None, 1_000);
    check_parity(&same_worker, &same_ref, "reclaim-same-55b-worker")?;
    assert!(same_worker.is_inline());

    let mut diff_worker = History::default();
    let mut diff_ref = History::default();
    let c_other = make_record(&RecSpec {
        state: b"running",
        version: 2,
        fence: 2,
        attempts: 0,
        updated_at: now + 35_000,
        next_run_at: Some(now + 65_000),
        lease: Some((b"other-worker", now + 65_000)),
        payload: true,
        result: false,
        error: false,
        kind: EventKind::Claimed,
    })?;
    push_both(&mut diff_worker, &mut diff_ref, &c1, 1, None, 1_000);
    push_both(&mut diff_worker, &mut diff_ref, &c_other, 1, None, 1_000);
    check_parity(&diff_worker, &diff_ref, "reclaim-different-worker")?;
    assert!(!diff_worker.is_inline());
    Ok(())
}
