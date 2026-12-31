//! A history with everything that an event may have.

use wf_application::commands::flow::history::{HistoryEvent, HistoryKind};
use wf_domain::history::RetryHistory;
use wf_domain::policy::{Backoff, BackoffKind, RetryPolicy};
use wf_domain::retry::RetryDecision;
use wf_types::version::TimestampMillis;

pub(super) fn rich_events() -> Vec<HistoryEvent> {
    vec![HistoryEvent {
        kind: HistoryKind::Released,
        at: 2_000,
        version: 2,
        state: b"queued".to_vec(),
        fence: 1,
        attempts: 1,
        lease: Some((b"w1".to_vec(), 20_000)),
        next_run_at: Some(20_000),
        priority: 1,
        refs: [Some(1), None, Some(1)],
        retry: Some(RetryHistory {
            decision: RetryDecision::Exhausted,
            run_state: b"queued".to_vec(),
            next_run_at: Some(TimestampMillis::new(25_000)),
            policy: RetryPolicy {
                max_retries: 2,
                backoff: Backoff {
                    kind: BackoffKind::Linear,
                    base_ms: 50,
                    max_ms: 500,
                    jitter_pct: 5,
                },
                exhausted_to: b"failed".to_vec(),
            },
        }),
        extras: [
            Some(b"{}".to_vec().into()),
            None,
            Some(b"{}".to_vec().into()),
            None,
            None,
            None,
            Some(b"1000-1".to_vec().into()),
        ],
    }]
}
