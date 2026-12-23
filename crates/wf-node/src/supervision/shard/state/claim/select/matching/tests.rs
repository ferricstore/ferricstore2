use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use wf_application::commands::queue::{ClaimFlows, Partition};
use wf_storage::cold::{ColdQueue, ColdStore};

use super::super::super::super::super::command::Logged;
use super::super::super::super::ShardState;
use super::Mode;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

static NEXT: AtomicU64 = AtomicU64::new(0);

fn shard() -> TestResult<ShardState> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let dir = std::env::temp_dir().join(format!(
        "wf-select-match-{}-{nanos}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let store = ColdStore::open(&dir).map_err(|error| format!("{error:?}"))?;
    let queue = Arc::new(ColdQueue::spawn(&store).map_err(|error| format!("{error:?}"))?);
    Ok(ShardState::new(
        60_000,
        (store, queue, (16 * 1024, Duration::ZERO)),
    ))
}

fn create(
    state: &mut ShardState,
    flow_type: &[u8],
    id: &[u8],
    state_name: &[u8],
    priority: u8,
) -> TestResult {
    let _ = state.apply(&Logged::Create {
        now: 1,
        partition: Partition::Auto(0),
        id: id.to_vec(),
        flow_type: flow_type.to_vec(),
        state: state_name.to_vec(),
        run_at: None,
        payload: None,
        priority,
    })?;
    Ok(())
}

fn claim_req(flow_type: &[u8], states: &[&[u8]], priority: Option<u8>) -> ClaimFlows {
    ClaimFlows {
        flow_type: flow_type.to_vec(),
        states: states.iter().map(|s| (*s).to_vec()).collect(),
        worker: b"w".to_vec(),
        lease_ms: 10_000,
        limit: 10,
        now_ms: None,
        reclaim: None,
        priority,
        block_ms: None,
        cancellation: None,
        partitions: None,
        any_partition: true,
        prefer: None,
        records: None,
        governance: wf_application::commands::queue::ClaimGovernance::default(),
    }
}

#[test]
fn direct_and_fallback_matching_cover_due_and_expired_across_many_types() -> TestResult {
    let mut state = shard()?;
    let state = &mut state;
    for i in 0_u32..100 {
        let kind = format!("other-{i}");
        let id = format!("o-{i}");
        create(state, kind.as_bytes(), id.as_bytes(), b"queued", 0)?;
    }
    create(state, b"jobs", b"j0", b"queued", 0)?;
    create(state, b"jobs", b"j2", b"queued", 2)?;
    create(state, b"jobs", b"jr", b"retry", 1)?;
    // Claim j0 so one target Flow is in STATE_RUNNING for Mode::Expired.
    let _ = state.apply(&Logged::Claim {
        now: 2,
        partition: Partition::Auto(0),
        id: b"j0".to_vec(),
        expected_state: b"queued".to_vec(),
        worker: b"w".to_vec(),
        token: b"w:2:1".to_vec(),
        lease_ms: 10_000,
        reclaim: false,
    })?;

    // Direct Due lookup with single state & duplicate states deduplicated.
    let req_dup = claim_req(b"jobs", &[b"queued", b"queued"], None);
    let got: Vec<u8> = state
        .matching(&req_dup, Mode::Due)
        .map(|(k, _)| k.priority)
        .collect();
    assert_eq!(got, vec![2]);

    // Direct Due lookup with priority filter and unknown state/type.
    let req_p1 = claim_req(b"jobs", &[b"retry"], Some(1));
    assert_eq!(state.matching(&req_p1, Mode::Due).count(), 1);
    let req_miss = claim_req(b"jobs", &[b"missing"], None);
    assert_eq!(state.matching(&req_miss, Mode::Due).count(), 0);
    let req_no_type = claim_req(b"unknown", &[b"queued"], None);
    assert_eq!(state.matching(&req_no_type, Mode::Due).count(), 0);

    // Fallback Scan when states is empty finds both `queued` (p2) and `retry` (p1).
    let req_any = claim_req(b"jobs", &[], None);
    let mut prios: Vec<u8> = state
        .matching(&req_any, Mode::Due)
        .map(|(k, _)| k.priority)
        .collect();
    prios.sort_unstable();
    assert_eq!(prios, vec![1, 2]);

    // Direct Expired lookup finds only STATE_RUNNING queue for `jobs`.
    let req_exp = claim_req(b"jobs", &[b"running"], None);
    let exp: Vec<u8> = state
        .matching(&req_exp, Mode::Expired)
        .map(|(k, _)| k.priority)
        .collect();
    assert_eq!(exp, vec![0]);
    Ok(())
}
