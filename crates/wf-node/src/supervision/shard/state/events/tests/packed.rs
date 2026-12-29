use wf_application::commands::flow::history::{HistoryEvent, HistoryKind};
use wf_domain::history::{EventKind, RetryHistory};
use wf_domain::policy::{Backoff, BackoffKind, RetryPolicy};
use wf_domain::retry::RetryDecision;
use wf_types::version::TimestampMillis;

use super::super::super::tally::Tally;
use super::super::History;

fn rich_event(index: u64, at: u64, with_retry: bool, all_extras: bool) -> HistoryEvent {
    let backoff = match index % 4 {
        0 => BackoffKind::None,
        1 => BackoffKind::Fixed,
        2 => BackoffKind::Linear,
        _ => BackoffKind::Exponential,
    };
    HistoryEvent {
        kind: if index.is_multiple_of(5) {
            HistoryKind::ValuePut
        } else if with_retry {
            HistoryKind::Event(EventKind::Retry)
        } else {
            HistoryKind::Event(EventKind::Transitioned)
        },
        at,
        version: index + 1,
        state: format!("s-{index}").into_bytes(),
        fence: index / 2,
        attempts: index % 7,
        lease: index
            .is_multiple_of(2)
            .then(|| (format!("worker-{index}").into_bytes(), at + 30_000)),
        next_run_at: (!index.is_multiple_of(3)).then_some(at + 5_000),
        priority: u8::try_from(index % 3).unwrap_or(0),
        refs: [
            Some(1),
            (index % 2 == 1).then_some(index + 1),
            with_retry.then_some(2),
        ],
        retry: with_retry.then(|| RetryHistory {
            decision: if index.is_multiple_of(2) {
                RetryDecision::Scheduled
            } else {
                RetryDecision::Exhausted
            },
            run_state: b"running".to_vec(),
            next_run_at: Some(TimestampMillis::new(at + 1_000)),
            policy: RetryPolicy {
                max_retries: 5,
                backoff: Backoff {
                    kind: backoff,
                    base_ms: 250,
                    max_ms: 10_000,
                    jitter_pct: 15,
                },
                exhausted_to: b"dead_letter".to_vec(),
            },
        }),
        extras: if all_extras {
            [
                Some(b"{\"v\":{\"version\":1}}".to_vec().into()),
                Some(b"{\"env\":\"prod\"}".to_vec().into()),
                Some(b"{\"s\":{\"k\":1}}".to_vec().into()),
                Some(b"sig".to_vec().into()),
                Some(b"active_timeout".to_vec().into()),
                Some(b"60000".to_vec().into()),
                Some(b"1000-1".to_vec().into()),
            ]
        } else {
            Default::default()
        },
    }
}

#[test]
fn encoded_history_push_drop_first_last_n_and_monotonic_floor_match_reference() {
    let mut history = History::default();
    let mut expected = Vec::new();
    let cap = 12_u64;
    let mut floor = 0_u64;

    // Push 30 diverse events (including backward timestamps that must clamp to
    // the monotonic floor, retry audits, leases, and all 7 extras) past cap=12.
    for i in 0..30_u64 {
        let raw_at = if i % 4 == 3 {
            floor.saturating_sub(50)
        } else {
            1_000 + i * 100
        };
        let mut ev = rich_event(i, raw_at, i.is_multiple_of(3), !i.is_multiple_of(2));
        history.push_clamped(&mut ev, Tally::default().recording(cap));
        floor = floor.max(raw_at);
        assert_eq!(ev.at, floor);
        expected.push(ev);
        if expected.len() > usize::try_from(cap).unwrap_or(usize::MAX) {
            expected.remove(0);
        }
        assert_eq!(history.len(), u32::try_from(expected.len()).unwrap_or(0));
        assert_eq!(history.last_at(), floor);
        assert_eq!(history.last().as_ref(), expected.last());
    }

    assert_eq!(history.events(), expected);
    for count in [0_usize, 1, 2, 5, 11, 12, 20] {
        let tail_start = expected.len().saturating_sub(count);
        assert_eq!(
            history.last_n(count),
            expected.get(tail_start..).unwrap_or_default()
        );
    }
}
