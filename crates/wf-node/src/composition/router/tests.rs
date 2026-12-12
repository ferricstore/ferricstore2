//! Unit and multi-shard routing tests for [`Router`] and per-`flow_type`
//! [`ShardSummary`] bitmasks: cache-line layout, priority isolation, shard
//! pruning, expiry isolation, reopen/snapshot preservation, and future/lease
//! wakeups.

use std::mem::{align_of, offset_of, size_of};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use wf_application::commands::queue::{
    ClaimFlows, ClaimGovernance, ClaimedFlow, CreateFlows, NewFlow, Partition, QueueService,
    shard_for_slot,
};

use super::super::{QueueNode, QueueNodeConfig};
use super::Router;
use crate::supervision::shard::ShardSummary;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const EMPTY: [usize; 0] = [];

static NEXT: AtomicU64 = AtomicU64::new(0);

fn temp_dir(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    std::env::temp_dir().join(format!(
        "wf-router-{label}-{}-{nanos}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ))
}

fn open_node(dir: &Path, shards: u16) -> TestResult<QueueNode> {
    let config = QueueNodeConfig {
        shards,
        snapshot_segments: 0,
        schedule_poll: None,
        ..QueueNodeConfig::default()
    };
    QueueNode::open(dir, config).map_err(|error| format!("open: {error:?}").into())
}

fn router_of(node: &QueueNode) -> TestResult<&Arc<Router>> {
    node.router
        .as_ref()
        .ok_or_else(|| "node has no router".into())
}

fn holder_shards(router: &Router, req: &ClaimFlows) -> Vec<usize> {
    router
        .holders(req, None)
        .into_iter()
        .map(|(index, _)| index)
        .collect()
}

fn holders_for(
    router: &Router,
    flow_type: &[u8],
    prio: Option<u8>,
    reclaim: Option<u8>,
) -> Vec<usize> {
    holder_shards(router, &claim_request(flow_type, prio, reclaim, None))
}

/// Finds `count` named partitions, one mapped to each shard `0..count`.
fn partitions_per_shard(prefix: &str, count: u16) -> TestResult<Vec<Vec<u8>>> {
    let mut found: Vec<Option<Vec<u8>>> = vec![None; usize::from(count)];
    for index in 0_u32..4_096 {
        let name = format!("{prefix}-{index}").into_bytes();
        let Some(shard) = shard_for_slot(Partition::parse(&name).slot(), count) else {
            continue;
        };
        if let Some(slot) = found.get_mut(usize::from(shard))
            && slot.is_none()
        {
            *slot = Some(name);
            if found.iter().all(Option::is_some) {
                break;
            }
        }
    }
    found
        .into_iter()
        .map(|slot| slot.ok_or_else(|| "could not cover every shard".into()))
        .collect()
}

/// Picks `count` flow types guaranteed to fall into pairwise-distinct 64-buckets.
fn distinct_flow_types(prefix: &str, count: usize) -> TestResult<Vec<Vec<u8>>> {
    let mut chosen: Vec<(usize, Vec<u8>)> = Vec::with_capacity(count);
    for index in 0_u32..1_024 {
        let name = format!("{prefix}-{index}").into_bytes();
        let bucket = ShardSummary::type_bucket(&name);
        if !chosen.iter().any(|(seen, _)| *seen == bucket) {
            chosen.push((bucket, name));
            if chosen.len() == count {
                return Ok(chosen.into_iter().map(|(_, name)| name).collect());
            }
        }
    }
    Err("could not find distinct buckets".into())
}

fn claim_request(
    flow_type: &[u8],
    priority: Option<u8>,
    reclaim: Option<u8>,
    block_ms: Option<u64>,
) -> ClaimFlows {
    ClaimFlows {
        flow_type: flow_type.to_vec(),
        states: Vec::new(),
        worker: b"w".to_vec(),
        lease_ms: 5_000,
        limit: 8,
        priority,
        partitions: None,
        any_partition: true,
        reclaim,
        block_ms,
        cancellation: None,
        now_ms: None,
        records: None,
        governance: ClaimGovernance::default(),
    }
}

fn create_one(
    node: &QueueNode,
    flow_type: &[u8],
    partition: &[u8],
    id: &[u8],
    priority: u8,
    run_at_ms: Option<u64>,
) -> TestResult {
    let (tx, rx) = mpsc::channel();
    node.create(
        CreateFlows {
            flow_type: flow_type.to_vec(),
            state: b"queued".to_vec(),
            run_at_ms,
            priority,
            flows: vec![NewFlow {
                id: id.to_vec(),
                partition: Some(partition.to_vec()),
                payload: None,
            }],
        },
        Box::new(move |result| {
            let _sent = tx.send(result);
        }),
    );
    let outcomes = rx
        .recv_timeout(Duration::from_secs(5))?
        .map_err(|error| format!("create: {error:?}"))?;
    if outcomes.len() != 1 {
        return Err(format!("expected 1 outcome, got {}", outcomes.len()).into());
    }
    Ok(())
}

fn seed_mixed(node: &QueueNode, flow_type: &[u8], parts: &[Vec<u8>]) -> TestResult {
    for (shard, part) in parts.iter().enumerate() {
        create_one(
            node,
            flow_type,
            part,
            format!("p0-{shard}").as_bytes(),
            0,
            None,
        )?;
        create_one(
            node,
            flow_type,
            part,
            format!("p2-{shard}").as_bytes(),
            2,
            None,
        )?;
    }
    Ok(())
}

fn claim_sync(node: &QueueNode, request: ClaimFlows) -> TestResult<Vec<ClaimedFlow>> {
    let (tx, rx) = mpsc::channel();
    node.claim(
        request,
        Box::new(move |result| {
            let _sent = tx.send(result);
        }),
    );
    rx.recv_timeout(Duration::from_secs(5))?
        .map_err(|error| format!("claim: {error:?}").into())
}

fn wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(0))
}

#[test]
fn claim_turn_is_isolated_on_its_own_cache_line() {
    assert!(align_of::<Router>() >= 64);
    assert_eq!(offset_of!(Router, claim_turn), 0);
    for offset in [
        offset_of!(Router, access),
        offset_of!(Router, shards),
        offset_of!(Router, shard_count),
        offset_of!(Router, auto_shard),
        offset_of!(Router, waiters),
        offset_of!(Router, running),
        offset_of!(Router, admission),
        offset_of!(Router, role),
        offset_of!(Router, poisoned),
        offset_of!(Router, reader),
    ] {
        assert!(
            offset >= 64,
            "field offset {offset} shares cache line with claim_turn"
        );
    }
}

#[test]
fn shard_summary_fits_all_type_masks_on_cache_line_zero() {
    assert_eq!(size_of::<ShardSummary>(), 128);
    assert_eq!(align_of::<ShardSummary>(), 64);
    for offset in [
        offset_of!(ShardSummary, ready),
        offset_of!(ShardSummary, leased),
        offset_of!(ShardSummary, expiry),
        offset_of!(ShardSummary, ready_p0),
        offset_of!(ShardSummary, ready_p1),
        offset_of!(ShardSummary, ready_p2),
        offset_of!(ShardSummary, leased_buckets),
        offset_of!(ShardSummary, priority_mask),
    ] {
        assert!(offset < 64, "summary field at {offset} left cache line 0");
    }
    assert_eq!(offset_of!(ShardSummary, backlog), 64);
}

#[test]
fn multi_tenant_priority_isolation_and_shard_pruning() -> TestResult {
    let dir = temp_dir("pruning");
    let node = open_node(&dir, 4)?;
    let parts = partitions_per_shard("prune", 4)?;
    let types = distinct_flow_types("tenant", 3)?;
    let [queue_a, queue_b, queue_c] = types.as_slice() else {
        return Err("expected 3 types".into());
    };

    seed_mixed(&node, queue_a, &parts)?;
    let part_2 = parts.get(2).ok_or("missing shard 2 partition")?;
    create_one(&node, queue_b, part_2, b"b0", 0, None)?;

    let router = router_of(&node)?;
    assert!(router.mixed_priorities_for(queue_a));
    assert!(!router.mixed_priorities_for(queue_b));
    assert!(!router.mixed_priorities_for(queue_c));

    assert_eq!(holders_for(router, queue_a, None, None), [0, 1, 2, 3]);
    assert_eq!(holders_for(router, queue_a, Some(1), None), EMPTY);
    assert_eq!(holders_for(router, queue_b, None, None), [2]);
    assert_eq!(holders_for(router, queue_b, Some(0), None), [2]);
    assert_eq!(holders_for(router, queue_b, Some(2), None), EMPTY);
    assert_eq!(holders_for(router, queue_c, None, None), EMPTY);

    let claimed = claim_sync(&node, claim_request(queue_b, None, None, None))?;
    assert_eq!(claimed.len(), 1);
    assert_eq!(holders_for(router, queue_b, None, None), EMPTY);
    assert_eq!(holders_for(router, queue_b, None, Some(50)), [2]);
    Ok(())
}

#[test]
fn multi_tenant_expiry_isolation_and_due_first() -> TestResult {
    let dir = temp_dir("expiry");
    let node = open_node(&dir, 4)?;
    let parts = partitions_per_shard("exp", 4)?;
    let types = distinct_flow_types("expq", 2)?;
    let [queue_a, queue_b] = types.as_slice() else {
        return Err("expected 2 types".into());
    };
    let part_0 = parts.first().ok_or("shard 0")?;
    let part_1 = parts.get(1).ok_or("shard 1")?;

    create_one(&node, queue_a, part_0, b"a-leased", 0, None)?;
    create_one(&node, queue_a, part_0, b"a-ready", 0, None)?;
    let mut lease_a = claim_request(queue_a, None, None, None);
    lease_a.limit = 1;
    lease_a.lease_ms = 50;
    assert_eq!(claim_sync(&node, lease_a)?.len(), 1);
    create_one(&node, queue_b, part_1, b"b-ready", 0, None)?;

    let router = router_of(&node)?;
    let expired_now = wall_ms().saturating_add(10_000);
    assert!(router.any_expired_for(queue_a, expired_now));
    assert!(!router.any_expired_for(queue_b, expired_now));

    // Lease queue_b on shards 0 & 1 while shard 0 still holds ready queue_a:
    // `due_first` must keep both shards instead of preferring shard 0 for queue_a.
    create_one(&node, queue_b, part_0, b"b-lease-0", 0, None)?;
    let mut lease_b = claim_request(queue_b, None, None, None);
    lease_b.limit = 4;
    assert_eq!(claim_sync(&node, lease_b)?.len(), 2);

    let reclaim_b = claim_request(queue_b, None, Some(0), None);
    let holders = router.holders(&reclaim_b, None);
    let first_round: Vec<usize> = router
        .due_first(&reclaim_b, false, holders)
        .into_iter()
        .map(|(index, _)| index)
        .collect();
    assert_eq!(first_round, [0, 1]);
    Ok(())
}

#[test]
fn reopen_preserves_masks_and_future_or_expiring_blocking_wakeups() -> TestResult {
    let dir = temp_dir("reopen-wake");
    let parts = partitions_per_shard("wake", 4)?;
    let types = distinct_flow_types("wakeq", 4)?;
    let [queue_a, queue_b, queue_future, queue_lease] = types.as_slice() else {
        return Err("expected 4 types".into());
    };
    let part_0 = parts.first().ok_or("shard 0")?;
    let part_1 = parts.get(1).ok_or("shard 1")?;
    let part_2 = parts.get(2).ok_or("shard 2")?;
    let part_3 = parts.get(3).ok_or("shard 3")?;

    {
        let node = open_node(&dir, 4)?;
        seed_mixed(&node, queue_a, &parts)?;
        create_one(&node, queue_b, part_1, b"b-snap", 1, None)?;
        create_one(&node, queue_b, part_2, b"b-leased", 0, None)?;
        let mut lease_b = claim_request(queue_b, Some(0), None, None);
        lease_b.lease_ms = 50;
        assert_eq!(claim_sync(&node, lease_b)?.len(), 1);
        let _snap = node
            .snapshot()
            .map_err(|error| format!("snapshot: {error:?}"))?;
        create_one(&node, queue_b, part_3, b"b-wal", 1, None)?;
    }

    let node = open_node(&dir, 4)?;
    let router = router_of(&node)?;
    assert!(router.mixed_priorities_for(queue_a));
    assert!(!router.mixed_priorities_for(queue_b));
    assert!(router.any_expired_for(queue_b, wall_ms().saturating_add(10_000)));
    assert!(!router.any_expired_for(queue_a, wall_ms().saturating_add(10_000)));
    assert_eq!(holders_for(router, queue_b, Some(1), None), [1, 3]);
    assert_eq!(holders_for(router, queue_b, Some(0), None), EMPTY);

    // Future-scheduled Flow on shard 2: holders prunes to [2] and blocking claim wakes when due.
    create_one(
        &node,
        queue_future,
        part_2,
        b"later",
        0,
        Some(wall_ms().saturating_add(120)),
    )?;
    let future_req = claim_request(queue_future, None, None, Some(3_000));
    assert_eq!(holder_shards(router, &future_req), [2]);
    let woken_future = claim_sync(&node, future_req)?;
    assert_eq!(
        woken_future.first().map(|flow| flow.id.as_slice()),
        Some(b"later".as_slice())
    );

    // Expiring lease on shard 0: holders prunes to [0] and blocking reclaim wakes on expiry.
    create_one(&node, queue_lease, part_0, b"expiring", 0, None)?;
    let mut take_lease = claim_request(queue_lease, None, None, None);
    take_lease.lease_ms = 120;
    assert_eq!(claim_sync(&node, take_lease)?.len(), 1);
    let reclaim_req = claim_request(queue_lease, None, Some(100), Some(3_000));
    assert_eq!(holder_shards(router, &reclaim_req), [0]);
    let reclaimed = claim_sync(&node, reclaim_req)?;
    assert_eq!(
        reclaimed.first().map(|flow| flow.id.as_slice()),
        Some(b"expiring".as_slice())
    );
    Ok(())
}
