use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use wf_application::commands::flow::children::{ChildGroup, SpawnChildren, Wait};
use wf_application::commands::flow::create::CreateFlow;
use wf_application::commands::flow::meta::Attributes;
use wf_application::commands::queue::Partition;
use wf_storage::cold::{ColdQueue, ColdStore};

use super::super::super::command::{Logged, RoundLog};
use super::super::store::{CompleteArgs, CreateArgs};
use super::super::{ShardState, flow_key};

static NEXT: AtomicU64 = AtomicU64::new(0);

fn fresh_shard() -> Result<ShardState, String> {
    let dir = std::env::temp_dir().join(format!(
        "wf-children-fanin-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let store = ColdStore::open(&dir).map_err(|e| format!("{e:?}"))?;
    let queue = Arc::new(ColdQueue::spawn(&store).map_err(|e| format!("{e:?}"))?);
    let mut state = ShardState::new(60_000, (store, queue, (16 * 1024, Duration::ZERO)));
    state.go_live();
    Ok(state)
}

fn make_child(id: Vec<u8>) -> CreateFlow {
    CreateFlow {
        id,
        flow_type: b"child".to_vec(),
        state: b"queued".to_vec(),
        partition_key: Some(b"p1".to_vec()),
        payload: Some(b"x".to_vec()),
        parent_flow_id: None,
        root_flow_id: None,
        correlation_id: None,
        idempotent: false,
        now_ms: None,
        run_at_ms: None,
        priority: 0,
        retention_ttl_ms: None,
        max_active_ms: None,
        history_hot_max_events: None,
        history_max_events: None,
        attributes: Attributes::new(),
        state_meta: BTreeMap::new(),
        values: BTreeMap::new(),
        value_refs: BTreeMap::new(),
        payload_ref: None,
    }
}

fn seed_parent_with_children(
    state: &mut ShardState,
    part: &Partition,
    count: u32,
) -> Result<(RoundLog, Option<super::super::super::command::Logged>), String> {
    let mut log = RoundLog::default();
    state
        .apply_create_direct(
            CreateArgs {
                now: 1_000,
                partition: part.clone(),
                id: b"parent".to_vec(),
                flow_type: b"parent",
                state: b"queued",
                run_at: None,
                payload: None,
                priority: 0,
            },
            Some(&mut log),
        )
        .map_err(|e| e.to_string())?;
    let claim_parent = Logged::Claim {
        now: 1_010,
        partition: part.clone(),
        id: b"parent".to_vec(),
        expected_state: b"queued".to_vec(),
        worker: b"w1".to_vec(),
        token: b"tok-p".to_vec(),
        lease_ms: 30_000,
        reclaim: false,
    };
    state.apply(&claim_parent).map_err(|e| e.to_string())?;
    log.push(claim_parent);

    let mut children = Vec::with_capacity(usize::try_from(count).unwrap_or(0));
    let mut group = ChildGroup {
        wait: Wait::All,
        fail_parent: true,
        cancel_children: true,
        success: b"done_wait".to_vec(),
        failure: b"failed".to_vec(),
        request_hash: b"hash".to_vec(),
        children: BTreeMap::new(),
        child_partitions: BTreeMap::new(),
        results: BTreeMap::new(),
        resolved: None,
    };
    for i in 0..count {
        let cid = format!("c-{i:02}").into_bytes();
        group.children.insert(cid.clone(), b"running".to_vec());
        group.child_partitions.insert(cid.clone(), b"p1".to_vec());
        children.push(make_child(cid));
    }
    let spawn = SpawnChildren {
        parent_id: b"parent".to_vec(),
        partition_key: b"p1".to_vec(),
        group_id: b"g1".to_vec(),
        group,
        from_state: Some(b"running".to_vec()),
        wait_state: Some(b"waiting".to_vec()),
        lease_token: Some(b"tok-p".to_vec()),
        fence: 1,
        now_ms: None,
        children,
    };
    let (spawn_res, spawn_logged) = state.spawn_children(1_020, spawn, part.clone());
    spawn_res.map_err(|e| e.to_string())?;
    Ok((log, spawn_logged))
}

#[test]
fn same_round_fanin_coalesces_64_children_into_one_parent_wal_record_and_replays()
-> Result<(), String> {
    let mut state = fresh_shard()?;
    let part = Partition::Named(b"p1".to_vec());
    let (log, spawn_logged) = seed_parent_with_children(&mut state, &part, 64)?;

    let mut complete_log = RoundLog::default();
    for i in 0..64_u32 {
        let cid = format!("c-{i:02}").into_bytes();
        let tok = format!("tok-{i:02}").into_bytes();
        let claim_child = Logged::Claim {
            now: 1_030,
            partition: part.clone(),
            id: cid.clone(),
            expected_state: b"queued".to_vec(),
            worker: b"w1".to_vec(),
            token: tok.clone(),
            lease_ms: 30_000,
            reclaim: false,
        };
        state.apply(&claim_child).map_err(|e| e.to_string())?;
        state
            .apply_complete_direct(
                CompleteArgs {
                    now: 1_040 + u64::from(i),
                    partition: &part,
                    id: &cid,
                    token: &tok,
                    fence: 1,
                    result: None,
                },
                Some(&mut complete_log),
            )
            .map_err(|e| e.to_string())?;
    }
    let settled = state.settle_children(1_200);
    assert_eq!(settled.len(), 1);
    assert_eq!(complete_log.other.len(), 0);
    assert_eq!(complete_log.raw_count, 64);

    let pkey = flow_key(part, b"parent".to_vec());
    let parent_entry = state.hot(&pkey).ok_or("parent missing")?;
    assert_eq!(parent_entry.record.state(), b"done_wait");
    assert_eq!(parent_entry.record.version(), 3 + 64);
    let live_events = parent_entry.history.events();
    assert_eq!(live_events.len(), 3 + 64);

    let mut replica = fresh_shard()?;
    for raw in log.raw_slices() {
        replica.apply_raw_record(raw).map_err(|e| e.to_string())?;
    }
    for logged in &log.other {
        replica.apply(logged).map_err(|e| e.to_string())?;
    }
    if let Some(logged) = spawn_logged {
        replica.apply(&logged).map_err(|e| e.to_string())?;
    }
    for logged in &settled {
        replica.apply(logged).map_err(|e| e.to_string())?;
    }
    let rep_parent = replica.hot(&pkey).ok_or("replica parent missing")?;
    assert_eq!(rep_parent.record.state(), b"done_wait");
    assert_eq!(rep_parent.record.version(), 3 + 64);
    assert_eq!(rep_parent.history.events().len(), live_events.len());
    Ok(())
}
