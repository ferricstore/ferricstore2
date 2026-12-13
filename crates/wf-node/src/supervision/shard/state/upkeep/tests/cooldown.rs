//! Upkeep waits out a cooldown between two compactions and between two index
//! prunes, and gives back partitions and buckets nothing is in any more.

use wf_application::commands::flow::info::{Kind, Read, Scope, Tally};
use wf_application::commands::queue::Partition;

use super::super::super::ShardState;
use super::{RETENTION_MS, SETTLE, TestResult, burst, checked, expire, finish, queued, shard};

/// A burst of `count` Flows, each in a partition of its own, that finish and
/// expire, leaving one Flow above every hole.
fn churn(shard: &mut ShardState, (tag, count): (&str, u32)) -> TestResult {
    let keys = burst(shard, (tag, count), true)?;
    queued(
        shard,
        &Partition::Auto(0),
        &format!("{tag}-live"),
        (10, None, 0),
    )?;
    shard.cool();
    shard.settle_cold(SETTLE);
    expire(shard, &keys)?;
    shard.records.shrink();
    Ok(())
}

#[test]
fn upkeep_waits_out_its_cooldown_for_both_compaction_and_index_prune() -> TestResult {
    let mut shard = shard(RETENTION_MS)?;
    shard.upkeep.floor = 64;
    churn(&mut shard, ("a", 1_500))?;
    shard.upkeep(100_000);
    assert_eq!((shard.upkeep.compactions, shard.upkeep.prunes), (1, 1));
    // A second burst: sparse again and grown past the floor, but too soon.
    churn(&mut shard, ("b", 1_500))?;
    let waiting = shard.records.slab_capacity();
    assert!(waiting >= 1_500, "slab capacity {waiting}");
    shard.upkeep(104_999);
    assert_eq!((shard.upkeep.compactions, shard.upkeep.prunes), (1, 1));
    assert_eq!(shard.records.slab_capacity(), waiting);
    shard.upkeep(105_000);
    assert_eq!((shard.upkeep.compactions, shard.upkeep.prunes), (2, 2));
    assert!(shard.records.slab_capacity() < waiting);
    checked(&shard)?;
    // Nothing is sparse or grown now: later ticks leave it alone.
    shard.upkeep(200_000);
    assert_eq!((shard.upkeep.compactions, shard.upkeep.prunes), (2, 2));
    Ok(())
}

#[test]
fn upkeep_gives_back_partitions_and_buckets_of_churned_named_partitions() -> TestResult {
    let mut shard = shard(RETENTION_MS)?;
    shard.upkeep.floor = 64;
    let kept = Partition::parse(b"kept");
    let keys = burst(&mut shard, ("gone", 5_000), true)?;
    queued(&mut shard, &kept, "stays", (10, None, 0))?;
    // Finished Flows still fill their buckets: the first prune only drops
    // the empty queued and running ones, and moves nothing in the slab.
    shard.upkeep(100_000);
    assert_eq!((shard.upkeep.compactions, shard.upkeep.prunes), (0, 1));
    assert!(shard.partitions.len() > 5_000);
    // They expire: the index does not grow, it is mostly empty.
    expire(&mut shard, &keys)?;
    shard.upkeep(105_000);
    assert_eq!(shard.upkeep.prunes, 2, "mostly empty counts as pruned");
    assert_eq!(shard.partitions.len(), 1, "only `kept` is in use");
    assert_eq!(shard.catalog.bucket_count(), 1);
    assert!(shard.leased_by_bucket.is_empty());
    checked(&shard)?;
    // A new partition is numbered, and found by its info.
    let fresh = Partition::parse(b"fresh");
    finish(&mut shard, &fresh, "new")?;
    let id = shard.partitions.lookup(&fresh).ok_or("not numbered")?;
    assert_eq!(shard.partitions.get(id), Some(&fresh));
    let read = Read {
        flow_type: b"jobs".to_vec(),
        scope: Scope::Partition(fresh),
        kind: Kind::Info,
    };
    let info = Tally::Info {
        states: [0, 0, 1, 0, 0],
        inflight: 0,
    };
    assert_eq!(shard.tally(&read, 106_000), info);
    Ok(())
}
