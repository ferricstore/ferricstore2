//! Byte-for-byte parity tests for [`super::encode_history_into`] against
//! `Term::List(events.map(event_term)).encode`.

use wf_domain::history::{EventKind, RetryHistory};
use wf_domain::policy::{Backoff, BackoffKind, RetryPolicy};
use wf_domain::retry::RetryDecision;
use wf_domain::workflow::{DirectCreate, create_direct};
use wf_types::identity::RecordId;
use wf_types::version::TimestampMillis;

use crate::commands::flow::record::{FlowMeta, hydrated, omitted};
use crate::commands::flow::term::Term;
use crate::routing::Partition;

use super::{HistoryEvent, HistoryKind, encode_history_into, encode_value_pair_into, event_term};

fn append_pairs(term: &mut Term, refs: [Option<u64>; 3], pairs: [&[(&str, Term); 2]; 3]) {
    let Term::List(parts) = term else {
        return;
    };
    let Some(Term::Map(fields)) = parts.get_mut(1) else {
        return;
    };
    for (present, pair) in refs.into_iter().zip(pairs) {
        if present.is_some() {
            fields.extend(pair.iter().map(|(k, v)| (k.as_bytes().to_vec(), v.clone())));
        }
    }
}

fn sample_events() -> [HistoryEvent; 2] {
    let ev_plain = HistoryEvent {
        kind: HistoryKind::Event(EventKind::Created),
        at: 1_000,
        version: 1,
        state: b"queued".to_vec(),
        fence: 0,
        attempts: 0,
        lease: None,
        next_run_at: Some(2_000),
        priority: 2,
        refs: [Some(1), None, None],
        retry: None,
        extras: [None, None, None, None, None, None, None],
    };
    let ev_rich = HistoryEvent {
        kind: HistoryKind::Rewound,
        at: 5_000,
        version: 4,
        state: b"running".to_vec(),
        fence: 3,
        attempts: 2,
        lease: Some((b"worker-7".to_vec(), 35_000)),
        next_run_at: None,
        priority: 1,
        refs: [Some(1), Some(2), Some(3)],
        retry: Some(RetryHistory {
            decision: RetryDecision::Scheduled,
            run_state: b"queued".to_vec(),
            next_run_at: Some(TimestampMillis::new(9_000)),
            policy: RetryPolicy {
                max_retries: 5,
                backoff: Backoff {
                    kind: BackoffKind::Exponential,
                    base_ms: 100,
                    max_ms: 5_000,
                    jitter_pct: 25,
                },
                exhausted_to: b"dead".to_vec(),
            },
        }),
        extras: [
            Some(b"{\"v\":1}".to_vec().into()),
            Some(b"{\"a\":2}".to_vec().into()),
            Some(b"{\"m\":3}".to_vec().into()),
            Some(b"sig-x".to_vec().into()),
            Some(b"timeout".to_vec().into()),
            Some(b"60000".to_vec().into()),
            Some(b"1000-1".to_vec().into()),
        ],
    };
    [ev_plain, ev_rich]
}

#[test]
fn direct_history_encoding_is_byte_identical_to_event_term_encode() -> Result<(), String> {
    let record = create_direct(
        None,
        DirectCreate {
            id: RecordId::new(b"flow-1".to_vec()).map_err(|e| format!("{e:?}"))?,
            now: TimestampMillis::new(1_000),
            workflow_type: b"jobs",
            state: b"queued",
            run_at: Some(TimestampMillis::new(1_000)),
            payload: Some(b"hello".to_vec()),
        },
    )
    .map_err(|e| format!("{e:?}"))?;
    let meta = FlowMeta {
        correlation_id: Some(b"corr-9".to_vec()),
        parent_flow_id: Some(b"parent-1".to_vec()),
        root_flow_id: Some(b"root-1".to_vec()),
        ..FlowMeta::default()
    };
    let partition = Partition::Named(b"tenant-a".to_vec());
    let [ev_plain, ev_rich] = sample_events();
    let list = [&ev_plain, &ev_rich];

    let mut direct = Vec::new();
    encode_history_into(&list, &record, &partition, &meta, |_, _| {}, &mut direct)
        .ok_or("direct encode failed")?;
    let expected_term = Term::List(
        list.iter()
            .map(|ev| event_term(ev, &record, &partition, &meta))
            .collect(),
    );
    let mut expected = Vec::new();
    expected_term
        .encode(&mut expected)
        .ok_or("term encode failed")?;
    assert_eq!(direct, expected);

    let payload_pair = hydrated("payload", b"hello", 65_536);
    let result_pair = omitted("result", 99_999);
    let error_pair = hydrated("error", b"boom", 65_536);
    let pairs = [&payload_pair, &result_pair, &error_pair];
    let mut direct_vals = Vec::new();
    encode_history_into(
        &list,
        &record,
        &partition,
        &meta,
        |refs, out_pairs| {
            for ((present, pair), slot) in refs.into_iter().zip(pairs).zip(out_pairs.iter_mut()) {
                if present.is_some() {
                    *slot = encode_value_pair_into(pair);
                }
            }
        },
        &mut direct_vals,
    )
    .ok_or("direct values encode failed")?;

    let expected_vals_term = Term::List(
        list.iter()
            .map(|ev| {
                let mut term = event_term(ev, &record, &partition, &meta);
                append_pairs(&mut term, ev.refs, pairs);
                term
            })
            .collect(),
    );
    let mut expected_vals = Vec::new();
    expected_vals_term
        .encode(&mut expected_vals)
        .ok_or("term values encode failed")?;
    assert_eq!(direct_vals, expected_vals);
    Ok(())
}
