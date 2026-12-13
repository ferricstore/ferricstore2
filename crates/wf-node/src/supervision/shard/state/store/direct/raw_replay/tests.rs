//! Equivalence tests proving [`ShardState::apply_raw_record`] produces the
//! exact same shard state as `Logged::decode` + [`ShardState::apply`] across
//! every hot-path WAL tag, cold stored fallback, and malformed inputs.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use wf_application::commands::queue::Partition;
use wf_domain::workflow::Outcome;
use wf_storage::cold::{ColdQueue, ColdStore};

use super::super::super::super::super::command::{DeltaLogged, Logged};
use super::super::super::super::{ShardState, flow_key, records::Found};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

static NEXT: AtomicU64 = AtomicU64::new(0);

fn shard() -> TestResult<ShardState> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let directory = std::env::temp_dir().join(format!(
        "wf-raw-replay-{}-{nanos}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let store = ColdStore::open(&directory).map_err(|error| format!("{error:?}"))?;
    let queue = Arc::new(ColdQueue::spawn(&store).map_err(|error| format!("{error:?}"))?);
    Ok(ShardState::new(
        60_000,
        (store, queue, (16 * 1024, Duration::ZERO)),
    ))
}

fn lifecycle_records(part: &Partition) -> Vec<Logged> {
    let mut records = complete_and_transition_records(part);
    records.extend(reclaim_fail_and_cancel_records(part));
    records.extend(credited_claim_records(part));
    records
}

fn complete_and_transition_records(part: &Partition) -> Vec<Logged> {
    vec![
        Logged::Create {
            now: 10,
            partition: part.clone(),
            id: b"f-complete".to_vec(),
            flow_type: b"jobs".to_vec(),
            state: b"queued".to_vec(),
            run_at: None,
            payload: Some(b"hello".to_vec()),
            priority: 1,
        },
        Logged::Claim {
            now: 20,
            partition: part.clone(),
            id: b"f-complete".to_vec(),
            expected_state: b"queued".to_vec(),
            worker: b"w1".to_vec(),
            token: b"tok1".to_vec(),
            lease_ms: 5_000,
            reclaim: false,
        },
        Logged::Delta(DeltaLogged::ExtendLease {
            now: 30,
            partition: part.clone(),
            id: b"f-complete".to_vec(),
            token: b"tok1".to_vec(),
            fence: 1,
            lease_ms: 10_000,
        }),
        Logged::Complete {
            now: 40,
            partition: part.clone(),
            id: b"f-complete".to_vec(),
            token: b"tok1".to_vec(),
            fence: 1,
            result: Some(b"done".to_vec()),
        },
        Logged::Create {
            now: 50,
            partition: part.clone(),
            id: b"f-step".to_vec(),
            flow_type: b"jobs".to_vec(),
            state: b"s0".to_vec(),
            run_at: None,
            payload: None,
            priority: 0,
        },
        Logged::Claim {
            now: 60,
            partition: part.clone(),
            id: b"f-step".to_vec(),
            expected_state: b"s0".to_vec(),
            worker: b"w1".to_vec(),
            token: b"tok-s".to_vec(),
            lease_ms: 5_000,
            reclaim: false,
        },
        Logged::Delta(DeltaLogged::StepContinue {
            now: 70,
            partition: part.clone(),
            id: b"f-step".to_vec(),
            from: b"s0".to_vec(),
            to: b"s1".to_vec(),
            token: b"tok-s".to_vec(),
            fence: 1,
            lease_ms: 5_000,
            worker: Some(b"w1".to_vec()),
        }),
        Logged::Create {
            now: 75,
            partition: part.clone(),
            id: b"f-trans".to_vec(),
            flow_type: b"jobs".to_vec(),
            state: b"s1".to_vec(),
            run_at: None,
            payload: None,
            priority: 0,
        },
        Logged::Claim {
            now: 78,
            partition: part.clone(),
            id: b"f-trans".to_vec(),
            expected_state: b"s1".to_vec(),
            worker: b"w1".to_vec(),
            token: b"tok2".to_vec(),
            lease_ms: 5_000,
            reclaim: false,
        },
        Logged::Delta(DeltaLogged::Transition {
            now: 80,
            partition: part.clone(),
            id: b"f-trans".to_vec(),
            from: b"running".to_vec(),
            to: b"s2".to_vec(),
            fence: 1,
            token: Some(b"tok2".to_vec()),
            run_at: Some(90),
        }),
    ]
}

fn reclaim_fail_and_cancel_records(part: &Partition) -> Vec<Logged> {
    vec![
        Logged::Claim {
            now: 100,
            partition: part.clone(),
            id: b"f-trans".to_vec(),
            expected_state: b"s2".to_vec(),
            worker: b"w2".to_vec(),
            token: b"tok3".to_vec(),
            lease_ms: 10,
            reclaim: false,
        },
        Logged::Claim {
            now: 200,
            partition: part.clone(),
            id: b"f-trans".to_vec(),
            expected_state: b"running".to_vec(),
            worker: b"w3".to_vec(),
            token: b"tok4".to_vec(),
            lease_ms: 5_000,
            reclaim: true,
        },
        Logged::Delta(DeltaLogged::Retry {
            now: 210,
            partition: part.clone(),
            id: b"f-trans".to_vec(),
            token: b"tok4".to_vec(),
            fence: 3,
            run_at: 300,
            error: Some(b"transient".to_vec()),
        }),
        Logged::Claim {
            now: 310,
            partition: part.clone(),
            id: b"f-trans".to_vec(),
            expected_state: b"s2".to_vec(),
            worker: b"w4".to_vec(),
            token: b"tok5".to_vec(),
            lease_ms: 5_000,
            reclaim: false,
        },
        Logged::Delta(DeltaLogged::Fail {
            now: 320,
            partition: part.clone(),
            id: b"f-trans".to_vec(),
            token: b"tok5".to_vec(),
            fence: 4,
            error: Some(b"boom".to_vec()),
        }),
        Logged::Create {
            now: 330,
            partition: part.clone(),
            id: b"f-cancel".to_vec(),
            flow_type: b"jobs".to_vec(),
            state: b"queued".to_vec(),
            run_at: None,
            payload: None,
            priority: 0,
        },
        Logged::Delta(DeltaLogged::Cancel {
            now: 340,
            partition: part.clone(),
            id: b"f-cancel".to_vec(),
            fence: 0,
            token: None,
            reason: Some(b"no-longer-needed".to_vec()),
        }),
        Logged::Create {
            now: 350,
            partition: part.clone(),
            id: b"f-signal".to_vec(),
            flow_type: b"jobs".to_vec(),
            state: b"waiting".to_vec(),
            run_at: None,
            payload: Some(b"payload-4k".to_vec()),
            priority: 0,
        },
        Logged::Delta(DeltaLogged::Signal {
            now: 360,
            partition: part.clone(),
            id: b"f-signal".to_vec(),
            signal: b"ping".to_vec(),
            transition_to: None,
            run_at: None,
        }),
        Logged::Delta(DeltaLogged::Signal {
            now: 370,
            partition: part.clone(),
            id: b"f-signal".to_vec(),
            signal: b"advance".to_vec(),
            transition_to: Some(b"ready".to_vec()),
            run_at: Some(380),
        }),
        Logged::Shared {
            partition: part.clone(),
            reference: b"ref-1".to_vec(),
            bytes: b"shared-payload".to_vec(),
            expires_at: None,
        },
    ]
}

fn credited_claim_records(part: &Partition) -> Vec<Logged> {
    vec![
        Logged::Create {
            now: 390,
            partition: part.clone(),
            id: b"f-credited".to_vec(),
            flow_type: b"jobs".to_vec(),
            state: b"queued".to_vec(),
            run_at: None,
            payload: Some(b"gov".to_vec()),
            priority: 0,
        },
        Logged::Delta(DeltaLogged::ClaimCredited {
            now: 400,
            partition: part.clone(),
            id: b"f-credited".to_vec(),
            expected_state: b"queued".to_vec(),
            worker: b"w-gov".to_vec(),
            token: b"tok-gov-1".to_vec(),
            lease_ms: 5_000,
            reclaim: false,
            scope: b"flow-running:jobs".to_vec(),
            shard_id: 2,
            reservation_id: b"res-gov-1".to_vec(),
        }),
        Logged::Delta(DeltaLogged::ClaimCredited {
            now: 6_000,
            partition: part.clone(),
            id: b"f-credited".to_vec(),
            expected_state: b"running".to_vec(),
            worker: b"w-gov2".to_vec(),
            token: b"tok-gov-2".to_vec(),
            lease_ms: 5_000,
            reclaim: true,
            scope: b"flow-running:jobs".to_vec(),
            shard_id: 3,
            reservation_id: b"res-gov-2".to_vec(),
        }),
        Logged::Complete {
            now: 6_100,
            partition: part.clone(),
            id: b"f-credited".to_vec(),
            token: b"tok-gov-2".to_vec(),
            fence: 2,
            result: Some(b"ok".to_vec()),
        },
        Logged::Delta(DeltaLogged::StartAndClaim {
            now: 6_200,
            partition: part.clone(),
            id: b"f-start-claim".to_vec(),
            flow_type: b"jobs".to_vec(),
            state: b"step1".to_vec(),
            worker: b"w-sc".to_vec(),
            lease_ms: 5_000,
            payload: Some(b"sc-payload".to_vec()),
            priority: 2,
        }),
    ]
}

#[test]
fn apply_raw_record_matches_decoded_apply_for_all_hot_tags_and_stored_fallback() -> TestResult {
    let part = Partition::Auto(7);
    let mut reference = shard()?;
    let mut borrowed = shard()?;
    for change in lifecycle_records(&part) {
        let encoded = change.encode().ok_or("encode failed")?;
        let ref_out = reference.apply(&change)?;
        let raw_out = borrowed.apply_raw_record(&encoded)?;
        if ref_out != Outcome::Changed || raw_out != ref_out {
            return Err(format!("outcome mismatch: {raw_out:?} vs {ref_out:?}").into());
        }
    }
    for id in [
        b"f-complete".as_slice(),
        b"f-step",
        b"f-trans",
        b"f-cancel",
        b"f-signal",
        b"f-credited",
        b"f-start-claim",
    ] {
        let key = flow_key(part.clone(), id.to_vec());
        let (Some(Found::Hot(left)), Some(Found::Hot(right))) =
            (reference.records.find(&key), borrowed.records.find(&key))
        else {
            return Err(format!("expected hot entry for {id:?}").into());
        };
        if left.record != right.record || left.priority != right.priority || left.meta != right.meta
        {
            return Err(format!("state mismatch for {id:?}").into());
        }
    }
    if reference.take_credit_releases() != borrowed.take_credit_releases() {
        return Err("credit releases mismatch after credited replay".into());
    }
    if reference.ready != borrowed.ready || reference.leased != borrowed.leased {
        return Err("queue counters mismatch".into());
    }
    if reference.shared.get(b"ref-1".as_slice()) != borrowed.shared.get(b"ref-1".as_slice()) {
        return Err("shared fallback mismatch".into());
    }
    Ok(())
}

#[test]
fn apply_raw_record_rejects_empty_truncated_and_trailing_bytes() -> TestResult {
    let part = Partition::Auto(3);
    let mut state = shard()?;
    if state.apply_raw_record(&[]).is_ok() {
        return Err("empty record must fail".into());
    }
    let create = Logged::Create {
        now: 1,
        partition: part,
        id: b"f1".to_vec(),
        flow_type: b"jobs".to_vec(),
        state: b"queued".to_vec(),
        run_at: None,
        payload: None,
        priority: 0,
    };
    let encoded = create.encode().ok_or("encode")?;
    let truncated = encoded
        .get(..encoded.len().saturating_sub(1))
        .ok_or("slice")?;
    if state.apply_raw_record(truncated).is_ok() {
        return Err("truncated record must fail".into());
    }
    let mut with_trailing = encoded;
    with_trailing.push(0xFF);
    if state.apply_raw_record(&with_trailing).is_ok() {
        return Err("record with trailing bytes must fail".into());
    }
    Ok(())
}
