//! A leader takes no snapshots, so it compacts its hot slab and prunes its
//! empty indexes on its own, from the idle branch (ADR-025 addendum).

mod cooldown;
mod differential;
mod preferred;
mod slots;
mod stubs;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use wf_application::commands::queue::{ClaimFlows, ClaimGovernance, PackedClaimedFlows, Partition};
use wf_domain::workflow::Outcome;
use wf_storage::cold::{ColdQueue, ColdStore};

use super::super::super::command::{Logged, RoundLog};
use super::super::super::driver::idle;
use super::super::records::SlotId;
use super::super::{QueueKey, ShardState};

pub(super) type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

pub(super) const RETENTION_MS: u64 = 60_000;
/// Short enough for the differential's Flows to expire within its rounds.
pub(super) const RETENTION_MS_SHORT: u64 = 2_000;
pub(super) const SETTLE: Duration = Duration::from_secs(30);
static NEXT: AtomicU64 = AtomicU64::new(0);

/// A live shard with a cold store of its own.
pub(super) fn shard(retention_ms: u64) -> TestResult<ShardState> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let directory = std::env::temp_dir().join(format!(
        "wf-upkeep-{}-{nanos}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let store = ColdStore::open(&directory).map_err(|error| format!("{error:?}"))?;
    let queue = Arc::new(ColdQueue::spawn(&store).map_err(|error| format!("{error:?}"))?);
    let mut shard = ShardState::new(retention_ms, (store, queue, (16 * 1024, Duration::ZERO)));
    shard.go_live();
    Ok(shard)
}

/// `Ok` when `holds`, else an error saying `what` (helpers outside a test
/// function cannot assert).
pub(super) fn ensure(holds: bool, what: &str) -> TestResult {
    if holds {
        Ok(())
    } else {
        Err(what.to_owned().into())
    }
}

pub(super) fn apply(shard: &mut ShardState, change: &Logged) -> TestResult {
    let outcome = shard.apply(change);
    if outcome == Ok(Outcome::Changed) {
        Ok(())
    } else {
        Err(format!("{change:?} decided {outcome:?}").into())
    }
}

/// Creates Flow `id` of type `jobs`, queued at `now`, due at `run_at`.
pub(super) fn queued(
    shard: &mut ShardState,
    partition: &Partition,
    id: &str,
    (now, run_at, priority): (u64, Option<u64>, u8),
) -> TestResult {
    apply(
        shard,
        &Logged::Create {
            now,
            partition: partition.clone(),
            id: id.as_bytes().to_vec(),
            flow_type: b"jobs".to_vec(),
            state: b"queued".to_vec(),
            run_at,
            payload: Some(b"p".to_vec()),
            priority,
        },
    )
}

/// Creates, claims and completes Flow `id` at times 1 to 3.
pub(super) fn finish(shard: &mut ShardState, partition: &Partition, id: &str) -> TestResult {
    queued(shard, partition, id, (1, None, 0))?;
    let claim = Logged::Claim {
        now: 2,
        partition: partition.clone(),
        id: id.as_bytes().to_vec(),
        expected_state: b"queued".to_vec(),
        worker: b"w".to_vec(),
        token: b"t".to_vec(),
        lease_ms: 60_000,
        reclaim: false,
    };
    apply(shard, &claim)?;
    apply(
        shard,
        &Logged::Complete {
            now: 3,
            partition: partition.clone(),
            id: id.as_bytes().to_vec(),
            token: b"t".to_vec(),
            fence: 1,
            result: None,
        },
    )
}

/// `count` finished Flows of `tag`, each in a partition of its own when
/// `named`, else in the auto partition; their keys.
pub(super) fn burst(
    shard: &mut ShardState,
    (tag, count): (&str, u32),
    named: bool,
) -> TestResult<Vec<(Partition, Vec<u8>)>> {
    let mut keys = Vec::new();
    for number in 0..count {
        let partition = if named {
            Partition::parse(format!("{tag}-p{number}").as_bytes())
        } else {
            Partition::Auto(0)
        };
        let id = format!("{tag}-{number}");
        finish(shard, &partition, &id)?;
        keys.push((partition, id.into_bytes()));
    }
    Ok(keys)
}

/// Removes the finished Flows `keys` once their retention is over.
pub(super) fn expire(shard: &mut ShardState, keys: &[(Partition, Vec<u8>)]) -> TestResult {
    for chunk in keys.chunks(500) {
        let now = 3 + RETENTION_MS;
        apply(
            shard,
            &Logged::Expire {
                now,
                keys: chunk.to_vec(),
            },
        )?;
    }
    Ok(())
}

pub(super) fn claim_request(limit: usize) -> ClaimFlows {
    ClaimFlows {
        flow_type: b"jobs".to_vec(),
        states: Vec::new(),
        worker: b"worker-1".to_vec(),
        lease_ms: 30_000,
        limit,
        reclaim: None,
        priority: None,
        partitions: None,
        any_partition: true,
        prefer: None,
        block_ms: None,
        cancellation: None,
        now_ms: None,
        records: None,
        governance: ClaimGovernance::default(),
    }
}

/// The ids of a claim reply, sorted.
pub(super) fn claimed_ids(claimed: &PackedClaimedFlows) -> Vec<Vec<u8>> {
    let mut ids: Vec<Vec<u8>> = claimed
        .items
        .iter()
        .map(|item| item.id.slice(&claimed.data).to_vec())
        .collect();
    ids.sort();
    ids
}

/// Completes every Flow of a claim reply that took `partition`'s Flows.
pub(super) fn complete_all(
    shard: &mut ShardState,
    claimed: &PackedClaimedFlows,
    (now, partition): (u64, &Partition),
) -> TestResult {
    for item in &claimed.items {
        apply(
            shard,
            &Logged::Complete {
                now,
                partition: partition.clone(),
                id: item.id.slice(&claimed.data).to_vec(),
                token: item.lease_token.slice(&claimed.data).to_vec(),
                fence: item.fence,
                result: None,
            },
        )?;
    }
    Ok(())
}

impl ShardState {
    /// Checks one slot of a due queue against the slab: it holds the Flow that
    /// the queue and due time say, and the table knows it there.
    fn check_queued_slot(
        &self,
        queue: QueueKey,
        at: (u64, u64),
        slot: SlotId,
    ) -> Result<(), String> {
        let (key, entry) = (self.records.slot_kv(slot))
            .ok_or_else(|| format!("{queue:?} {at:?}: {slot:?} names no hot Flow"))?;
        if Self::queue_slot(entry) != Some((queue, at)) {
            return Err(format!(
                "{queue:?} {at:?}: {slot:?} holds {key:?}, not due there"
            ));
        }
        if self.records.hot_slot_key(key) != Some(slot) {
            return Err(format!(
                "{key:?}: queued under {slot:?}, the table has another"
            ));
        }
        Ok(())
    }

    /// Checks every `SlotId` the queues hold against the slab, both ways:
    /// each indexed slot holds the Flow that its queue and due time say, and
    /// each Flow that belongs in a queue is in it under the slot it has now
    /// (review rule 4).
    pub(in super::super) fn check_slot_indexes(&self) -> Result<(), String> {
        let mut indexed = 0_usize;
        for (&queue, due) in &self.queues {
            for (&at, &slot) in due.iter() {
                self.check_queued_slot(queue, at, slot)?;
                indexed = indexed.saturating_add(1);
            }
        }
        let mut owed = 0_usize;
        for (key, entry) in self.records.hot() {
            let Some((queue, at)) = Self::queue_slot(entry) else {
                continue;
            };
            owed = owed.saturating_add(1);
            let slot = self.records.hot_slot_key(key);
            let queued = (self.queues.get(&queue))
                .and_then(|due| due.range(at..=at).next().map(|(_, &held)| held));
            if queued != slot {
                return Err(format!("{key:?}: missing from {queue:?} at {at:?}"));
            }
        }
        if indexed == owed {
            Ok(())
        } else {
            Err(format!("{indexed} queued slots for {owed} queued Flows"))
        }
    }
}

/// Everything about a Flow's queue slot that a compaction must not change.
fn checked(shard: &ShardState) -> TestResult {
    shard.check_slot_indexes()?;
    shard.check_type_bucket_invariants()?;
    Ok(())
}

#[test]
fn upkeep_compacts_a_leader_slab_no_snapshot_ever_visits() -> TestResult {
    let mut shard = shard(RETENTION_MS)?;
    shard.upkeep.floor = 64;
    let keys = burst(&mut shard, ("done", 6_000), false)?;
    // The Flows that stay were created last: they sit above every hole.
    let auto = Partition::Auto(0);
    for number in 0..10 {
        queued(&mut shard, &auto, &format!("live-{number}"), (10, None, 0))?;
    }
    queued(&mut shard, &auto, "later", (10, Some(9_999_999), 0))?;
    shard.cool();
    shard.settle_cold(SETTLE);
    expire(&mut shard, &keys)?;
    shard.records.shrink();
    // The bug: the Flow created last keeps the burst's slots resident.
    let peak = shard.records.slab_capacity();
    assert!(peak >= 6_000, "slab capacity {peak}");
    assert!(shard.records.slab_free_len() > 5_000);
    checked(&shard)?;
    shard.upkeep(100_000);
    assert_eq!(shard.upkeep.compactions, 1);
    assert_eq!(shard.records.slab_free_len(), 0);
    let capacity = shard.records.slab_capacity();
    assert!(capacity <= 64, "slab capacity stayed {capacity}");
    checked(&shard)?;
    // The relocated Flows are the ones claimed, and they complete.
    let mut log = RoundLog::default();
    let claimed = shard.claim_packed(100, &claim_request(100), (100, None), None, &mut log);
    let expected: Vec<Vec<u8>> = (0..10).map(|n| format!("live-{n}").into_bytes()).collect();
    assert_eq!(claimed_ids(&claimed), expected);
    complete_all(&mut shard, &claimed, (101, &auto))?;
    assert_eq!(
        (shard.ready(), shard.leased()),
        (1, 0),
        "only `later` waits"
    );
    checked(&shard)
}

#[test]
fn idle_gives_memory_back_only_when_cold_work_is_done() -> TestResult {
    let mut shard = shard(RETENTION_MS)?;
    shard.upkeep.floor = 64;
    let auto = Partition::Auto(0);
    // A burst that went to disk and expired leaves the slab sparse, held up
    // by the Flows created after it: idle would compact it right now.
    let keys = burst(&mut shard, ("done", 3_000), false)?;
    for number in 0..10 {
        queued(&mut shard, &auto, &format!("live-{number}"), (10, None, 0))?;
    }
    queued(&mut shard, &auto, "later", (10, Some(9_999_999), 0))?;
    shard.cool();
    shard.settle_cold(SETTLE);
    expire(&mut shard, &keys)?;
    shard.records.shrink();
    let reserved = shard.records.slab_capacity();
    assert!(shard.records.slab_sparse(shard.upkeep.floor), "{reserved}");
    // A second burst finishes. The slab stays sparse (the Flows reuse the
    // holes), but they are about to go to disk and are not worth moving:
    // idle sends them and moves nothing while that is in flight.
    burst(&mut shard, ("again", 300), false)?;
    assert!(shard.needs_cool());
    assert!(shard.records.slab_sparse(shard.upkeep.floor));
    idle(&mut shard, 100_000);
    assert_eq!(shard.upkeep.compactions, 0, "nothing moved while in flight");
    assert_eq!(shard.records.slab_capacity(), reserved);
    assert!(shard.needs_cool(), "the cold write is in flight");
    assert!(shard.records.slab_sparse(shard.upkeep.floor));
    // Answered, nothing is pending: the next idle tick compacts, once.
    shard.settle_cold(SETTLE);
    assert!(!shard.needs_cool());
    assert_eq!(shard.upkeep.compactions, 0, "nothing ran in between");
    idle(&mut shard, 100_001);
    assert_eq!(shard.upkeep.compactions, 1);
    assert!(shard.records.slab_capacity() <= 64);
    idle(&mut shard, 100_002);
    assert_eq!(
        shard.upkeep.compactions, 1,
        "a compacted slab is left alone"
    );
    checked(&shard)
}
