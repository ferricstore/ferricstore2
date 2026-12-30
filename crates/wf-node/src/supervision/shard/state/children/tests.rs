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
        reader: None,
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
    let mut group = ChildGroup::new(
        Wait::All,
        true,
        true,
        b"done_wait".to_vec(),
        b"failed".to_vec(),
    );
    group.request_hash = b"hash".to_vec();
    for i in 0..count {
        let cid = format!("c-{i:02}").into_bytes();
        group.add_running(&cid, b"p1".to_vec());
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
        reader: None,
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

fn complete_child_and_settle(
    state: &mut ShardState,
    part: &Partition,
    index: u32,
    now: u64,
) -> Result<Vec<Logged>, String> {
    let cid = format!("c-{index:02}").into_bytes();
    let tok = format!("tok-{index:02}").into_bytes();
    let claim_child = Logged::Claim {
        now: 1_030 + u64::from(index),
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
                now,
                partition: part,
                id: &cid,
                token: &tok,
                fence: 1,
                result: None,
            },
            None,
        )
        .map_err(|e| e.to_string())?;
    Ok(state.settle_children(now))
}

fn replay_logs(
    log: &RoundLog,
    spawn_logged: Option<&Logged>,
    replay_log: &[Logged],
) -> Result<ShardState, String> {
    let mut replica = fresh_shard()?;
    for raw in log.raw_slices() {
        replica.apply_raw_record(raw).map_err(|e| e.to_string())?;
    }
    for logged in &log.other {
        replica.apply(logged).map_err(|e| e.to_string())?;
    }
    if let Some(logged) = spawn_logged {
        replica.apply(logged).map_err(|e| e.to_string())?;
    }
    for logged in replay_log {
        replica.apply(logged).map_err(|e| e.to_string())?;
    }
    Ok(replica)
}

#[test]
fn incremental_non_resolving_fanin_and_value_put_preserve_indexes_and_replay() -> Result<(), String>
{
    use wf_application::commands::flow::value::ValuePut;

    let mut state = fresh_shard()?;
    let part = Partition::Named(b"p1".to_vec());
    let (log, spawn_logged) = seed_parent_with_children(&mut state, &part, 16)?;
    let pkey = flow_key(part.clone(), b"parent".to_vec());
    let mut replay_log: Vec<Logged> = Vec::new();

    for i in 0..15_u32 {
        let settled = complete_child_and_settle(&mut state, &part, i, 2_000 + u64::from(i) * 10)?;
        assert_eq!(settled.len(), 1);
        replay_log.extend(settled);
    }

    let make_put = |val: &[u8], over: bool, now: u64| ValuePut {
        named: Some((b"parent".to_vec(), b"doc".to_vec())),
        shared_ref: None,
        shared_owner: None,
        reader: None,
        partition_key: Some(b"p1".to_vec()),
        value: val.to_vec(),
        override_value: over,
        ttl_ms: None,
        now_ms: Some(now),
    };
    let (res1, log1) = state.value_put(3_000, &make_put(b"v1", false, 3_000), part.clone());
    assert!(res1.is_ok());
    replay_log.push(log1.ok_or("expected value_put log")?);

    let ver_before_conflict = state.hot(&pkey).ok_or("parent")?.record.version();
    let (conflict_res, conflict_log) =
        state.value_put(3_010, &make_put(b"v2", false, 3_010), part.clone());
    assert!(conflict_res.is_err());
    assert!(conflict_log.is_none());
    assert_eq!(
        state.hot(&pkey).ok_or("parent")?.record.version(),
        ver_before_conflict
    );

    let (res2, log2) = state.value_put(3_020, &make_put(b"v2", true, 3_020), part.clone());
    assert!(res2.is_ok());
    replay_log.push(log2.ok_or("expected override log")?);

    let (res_dup, log_dup) = state.value_put(3_030, &make_put(b"v2", false, 3_030), part.clone());
    assert!(res_dup.is_ok());
    assert!(log_dup.is_none());

    let final_settled = complete_child_and_settle(&mut state, &part, 15, 3_050)?;
    assert_eq!(final_settled.len(), 1);
    replay_log.extend(final_settled);

    let live = state.hot(&pkey).ok_or("live parent")?;
    assert_eq!(live.record.state(), b"done_wait");
    assert_eq!(live.record.version(), 3 + 16 + 2);
    assert_eq!(live.record.updated_at().get(), 3_050);
    let live_meta = live.meta.as_deref().ok_or("live meta")?;
    assert_eq!(
        live_meta.values.get(b"doc".as_slice()).map(|v| v.version),
        Some(2)
    );
    assert_eq!(live_meta.retained.len(), 1);
    let live_events = live.history.events();
    assert_eq!(live_events.len(), 3 + 16 + 2);

    let replica = replay_logs(&log, spawn_logged.as_ref(), &replay_log)?;
    let rep = replica.hot(&pkey).ok_or("replica parent")?;
    assert_eq!(rep.record, live.record);
    assert_eq!(rep.history.events(), live_events);
    let rep_meta = rep.meta.as_deref().ok_or("replica meta")?;
    assert_eq!(rep_meta.values, live_meta.values);
    assert_eq!(rep_meta.child_groups, live_meta.child_groups);
    assert_eq!(rep_meta.retained, live_meta.retained);
    Ok(())
}
