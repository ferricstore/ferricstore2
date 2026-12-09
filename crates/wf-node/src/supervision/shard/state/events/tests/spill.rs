use std::collections::BTreeMap;

use wf_application::commands::flow::Term;
use wf_application::commands::flow::history::{HistoryEvent, HistoryKind};
use wf_application::commands::flow::record::FlowMeta;
use wf_domain::history::{EventKind, RetryHistory};
use wf_domain::policy::{Backoff, BackoffKind, RetryPolicy};
use wf_domain::retry::RetryDecision;
use wf_types::version::TimestampMillis;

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
            "next-run-in-past",
            RecSpec {
                updated_at: 10_050,
                next_run_at: Some(9_000),
                version: 2,
                ..base
            },
            1,
            1_000,
        ),
        (
            "next-delta-gt-u32",
            RecSpec {
                updated_at: 10_050,
                next_run_at: Some(10_050 + u64::from(u32::MAX) + 1),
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
        extras: [None, None, None, Some(b"sig".to_vec()), None, None, None],
    };
    fast.push(&retry_event, 1_000);
    reference.push(&retry_event, 1_000);
    check_parity(&fast, &reference, "generic-push-after-inline")
}
