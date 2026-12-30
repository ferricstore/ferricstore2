//! The index of preferred partitions holds what the queues hold.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use wf_application::commands::queue::{ClaimFlows, ClaimGovernance, Partition, Preference};
use wf_storage::cold::{ColdQueue, ColdStore};

use super::super::super::command::Logged;
use super::super::{QueueKey, ShardState};
use super::{KEPT_MS, MAX_TRACKED_PAIRS, PRUNE_EVERY_MS, Tracked};

type Slots = BTreeSet<(u32, u32, u32, u8, (u64, u64))>;
type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

static NEXT: AtomicU64 = AtomicU64::new(0);

impl ShardState {
    /// Every pair the index has, compared with a walk of the queues.
    pub(in super::super) fn check_preferred_index(&self) -> Result<(), String> {
        let mut held = Slots::new();
        for (&(type_id, part_id), tracked) in &self.preferred.pairs {
            for (&(state_id, priority), times) in &tracked.queues {
                let slots = times.iter().map(|(slot, ())| *slot);
                held.extend(slots.map(|slot| (type_id, part_id, state_id, priority, slot)));
            }
        }
        let mut owed = Slots::new();
        for (queue, due) in &self.queues {
            let QueueKey {
                type_id,
                state_id,
                priority,
            } = *queue;
            for (&slot, &slot_id) in due.iter() {
                let entry = self.records.slot(slot_id).ok_or("a queued slot is empty")?;
                let tracked = self.preferred.tracks(type_id, entry.part_id);
                owed.extend(tracked.then_some((type_id, entry.part_id, state_id, priority, slot)));
            }
        }
        if held == owed {
            Ok(())
        } else {
            Err(format!(
                "missing {:?}, left over {:?}",
                owed.difference(&held).collect::<Vec<_>>(),
                held.difference(&owed).collect::<Vec<_>>()
            ))
        }
    }

    /// How many pairs the index has.
    pub(in super::super) fn preferred_pairs(&self) -> usize {
        self.preferred.pairs.len()
    }
}

fn shard() -> TestResult<ShardState> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let dir = std::env::temp_dir().join(format!(
        "wf-preferred-{}-{nanos}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let store = ColdStore::open(&dir).map_err(|error| format!("{error:?}"))?;
    let queue = Arc::new(ColdQueue::spawn(&store).map_err(|error| format!("{error:?}"))?);
    let mut shard = ShardState::new(60_000, (store, queue, (16 * 1024, Duration::ZERO)));
    shard.go_live();
    Ok(shard)
}

fn create_queued(shard: &mut ShardState, id: &str, partition: &str) -> TestResult {
    let _ = shard.apply(&Logged::Create {
        now: 1,
        partition: Partition::parse(partition.as_bytes()),
        id: id.as_bytes().to_vec(),
        flow_type: b"jobs".to_vec(),
        state: b"queued".to_vec(),
        run_at: Some(10),
        payload: None,
        priority: 0,
    })?;
    Ok(())
}

fn preferring(names: &[&str]) -> ClaimFlows {
    ClaimFlows {
        flow_type: b"jobs".to_vec(),
        states: Vec::new(),
        worker: b"w".to_vec(),
        lease_ms: 1_000,
        limit: 1,
        priority: None,
        partitions: None,
        any_partition: true,
        prefer: Some(Box::new(Preference {
            partitions: names
                .iter()
                .map(|name| Partition::parse(name.as_bytes()))
                .collect(),
            states: Vec::new(),
            window_ms: Preference::DEFAULT_WINDOW_MS,
            from_ms: None,
        })),
        reclaim: None,
        block_ms: None,
        cancellation: None,
        now_ms: None,
        records: None,
        governance: ClaimGovernance::default(),
    }
}

/// Keeps [`KEPT_MS`] in step with the ADR.
#[test]
fn a_pair_is_kept_for_ten_minutes() {
    assert_eq!(KEPT_MS, 10 * 60 * 1_000);
}

#[test]
fn tracked_pairs_are_capped_and_evict_oldest_used() -> TestResult {
    let mut shard = shard()?;
    let synthetic = MAX_TRACKED_PAIRS.saturating_sub(2);
    for idx in 0..synthetic {
        let part_id = u32::try_from(idx)?;
        shard.preferred.pairs.insert(
            (999, part_id),
            Tracked {
                used_at: 100_u64.saturating_add(u64::from(part_id)),
                ..Tracked::default()
            },
        );
    }
    for idx in 0..6 {
        create_queued(&mut shard, &format!("f{idx}"), &format!("p{idx}"))?;
    }
    // Batch insertion of 5 new pairs overflows by 3 and evicts the 3 oldest.
    shard.track_preferred(50_000, &preferring(&["p0", "p1", "p2", "p3", "p4"]));
    assert_eq!(shard.preferred_pairs(), MAX_TRACKED_PAIRS);
    for evicted in 0..3_u32 {
        assert!(!shard.preferred.tracks(999, evicted));
    }
    assert!(shard.preferred.tracks(999, 3));

    // Single insertion at capacity evicts the single oldest remaining entry.
    shard.track_preferred(50_001, &preferring(&["p5"]));
    assert_eq!(shard.preferred_pairs(), MAX_TRACKED_PAIRS);
    assert!(!shard.preferred.tracks(999, 3));
    assert!(shard.preferred.tracks(999, 4));
    shard.check_preferred_index()?;
    Ok(())
}

#[test]
fn forget_unused_if_due_prunes_stale_pairs_on_busy_shards_with_cooldown() -> TestResult {
    let mut shard = shard()?;
    for (id, part) in [("f1", "a"), ("f2", "b"), ("f3", "c")] {
        create_queued(&mut shard, id, part)?;
    }
    shard.track_preferred(1_000, &preferring(&["a"]));
    shard.track_preferred(50_000, &preferring(&["c"]));
    shard.track_preferred(500_000, &preferring(&["b"]));
    assert_eq!(shard.preferred_pairs(), 3);

    shard.forget_unused_preferred(PRUNE_EVERY_MS);
    assert_eq!(shard.preferred_pairs(), 3);

    // At 601_000, "a" hit KEPT_MS while "b" and "c" are still fresh.
    shard.forget_unused_preferred(601_000);
    assert_eq!(shard.preferred_pairs(), 2);

    // "c" expires at 650_000, but 655_000 is still inside PRUNE_EVERY_MS of 601_000.
    shard.forget_unused_preferred(655_000);
    assert_eq!(shard.preferred_pairs(), 2);

    // Once the cooldown elapses, "c" is pruned and only "b" remains.
    shard.forget_unused_preferred(601_000_u64.saturating_add(PRUNE_EVERY_MS));
    assert_eq!(shard.preferred_pairs(), 1);
    shard.check_preferred_index()?;
    Ok(())
}

#[test]
fn terminal_only_partitions_are_not_tracked() -> TestResult {
    let mut shard = shard()?;
    create_queued(&mut shard, "live", "active")?;
    create_queued(&mut shard, "done", "dead")?;
    let dead = Partition::parse(b"dead");
    let _ = shard.apply(&Logged::Claim {
        now: 10,
        partition: dead.clone(),
        id: b"done".to_vec(),
        expected_state: b"queued".to_vec(),
        worker: b"w".to_vec(),
        token: b"tok".to_vec(),
        lease_ms: 1_000,
        reclaim: false,
    })?;
    let _ = shard.apply(&Logged::Complete {
        now: 11,
        partition: dead,
        id: b"done".to_vec(),
        token: b"tok".to_vec(),
        fence: 1,
        result: None,
    })?;
    // Partition "dead" is still interned for retention, but has only terminal Flows.
    shard.track_preferred(20, &preferring(&["dead"]));
    assert_eq!(shard.preferred_pairs(), 0);

    shard.track_preferred(21, &preferring(&["active"]));
    assert_eq!(shard.preferred_pairs(), 1);

    // Once a non-terminal Flow arrives in "dead", it becomes tracked again.
    create_queued(&mut shard, "revived", "dead")?;
    shard.track_preferred(22, &preferring(&["dead"]));
    assert_eq!(shard.preferred_pairs(), 2);
    shard.check_preferred_index()?;
    Ok(())
}
