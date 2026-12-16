//! Upkeep gives back the map of stubs that a burst of finished Flows left
//! when their retention ran out (ADR-025 addendum, 1.3-S): expiry removes the
//! stubs but never gave the map their room.

use wf_application::commands::queue::Partition;

use super::super::super::ShardState;
use super::{RETENTION_MS, SETTLE, TestResult, burst, expire, shard};

/// `count` finished Flows of `tag`, on disk as stubs; their keys.
fn stubbed(
    shard: &mut ShardState,
    (tag, count): (&str, u32),
) -> TestResult<Vec<(Partition, Vec<u8>)>> {
    let keys = burst(shard, (tag, count), false)?;
    shard.cool();
    shard.settle_cold(SETTLE);
    Ok(keys)
}

#[test]
fn upkeep_leaves_the_map_of_live_stubs_alone() -> TestResult {
    let mut shard = shard(RETENTION_MS)?;
    shard.upkeep.floor = 64;
    stubbed(&mut shard, ("done", 6_000))?;
    let reserved = shard.records.stub_capacity();
    assert!(reserved >= 6_000, "stub capacity {reserved}");
    shard.upkeep(100_000);
    shard.upkeep(200_000);
    assert_eq!(shard.records.stub_capacity(), reserved);
    assert_eq!(shard.records.len(), 6_000);
    Ok(())
}

#[test]
fn upkeep_gives_back_the_map_of_stubs_a_burst_left() -> TestResult {
    let mut shard = shard(RETENTION_MS)?;
    shard.upkeep.floor = 64;
    let keys = stubbed(&mut shard, ("done", 6_000))?;
    let peak = shard.records.stub_capacity();
    expire(&mut shard, &keys)?;
    assert_eq!(shard.records.len(), 0, "every stub expired");
    // The bug: the map keeps the room of the burst's stubs (a removal can
    // leave a tombstone, which the capacity does not count, so not all of it).
    let kept = shard.records.stub_capacity();
    assert!(kept >= peak / 4, "stub capacity {kept} of {peak}");
    shard.upkeep(100_000);
    let capacity = shard.records.stub_capacity();
    assert!(capacity <= 64, "stub capacity stayed {capacity} of {kept}");
    // The map works after it shrank: new stubs are found and expire.
    let more = stubbed(&mut shard, ("more", 10))?;
    assert_eq!(shard.records.len(), 10);
    expire(&mut shard, &more)?;
    assert_eq!(shard.records.len(), 0);
    Ok(())
}

#[test]
fn upkeep_waits_out_its_cooldown_between_two_shrinks_of_the_map_of_stubs() -> TestResult {
    let mut shard = shard(RETENTION_MS)?;
    shard.upkeep.floor = 64;
    let first = stubbed(&mut shard, ("a", 6_000))?;
    expire(&mut shard, &first)?;
    shard.upkeep(100_000);
    assert!(shard.records.stub_capacity() <= 64);
    // A second burst: sparse again, but the map shrank a moment ago.
    let second = stubbed(&mut shard, ("b", 6_000))?;
    expire(&mut shard, &second)?;
    let waiting = shard.records.stub_capacity();
    assert!(waiting >= 1_500, "stub capacity {waiting}");
    shard.upkeep(104_999);
    assert_eq!(shard.records.stub_capacity(), waiting);
    shard.upkeep(105_000);
    assert!(shard.records.stub_capacity() <= 64);
    Ok(())
}

#[test]
fn an_idle_tick_releases_the_cold_files_the_expired_stubs_were_read_from() -> TestResult {
    let mut shard = shard(RETENTION_MS)?;
    let keys = stubbed(&mut shard, ("done", 100))?;
    let location = shard
        .records
        .stubs()
        .map(|(_, stub)| stub.location())
        .next()
        .ok_or("no stub")?;
    shard.cold.reader.borrow_mut().read_with(location, |_| ())?;
    assert_eq!(shard.cold.reader.borrow().open_files(), 1);
    expire(&mut shard, &keys)?;
    // The shard is idle: no read comes to look for the file the stubs left.
    shard.upkeep(100_000);
    let open = shard.cold.reader.borrow().open_files();
    assert_eq!(open, 0, "the reader still holds {open} deleted files");
    Ok(())
}

/// With the production floor (`COMPACT_FLOOR_SLOTS = 4_096`), expiring a
/// 6,000-stub burst leaves hashbrown tombstones that depress `capacity()` below
/// 4,096 even though the backing table still holds 8,192 buckets. Upkeep must
/// still detect the oversized table via its peak capacity and shrink it.
#[test]
fn upkeep_shrinks_stub_map_under_production_floor_even_with_tombstones() -> TestResult {
    let mut shard = shard(RETENTION_MS)?;
    // Production default floor (4_096), NOT lowered to 64.
    let keys = stubbed(&mut shard, ("burst", 6_000))?;
    assert!(shard.records.stub_capacity() >= 6_000);
    expire(&mut shard, &keys)?;
    assert_eq!(shard.records.len(), 0);
    shard.upkeep(100_000);
    assert!(
        shard.records.stub_capacity() <= 64,
        "stub capacity {} stayed oversized under production floor after tombstones",
        shard.records.stub_capacity()
    );
    Ok(())
}

/// Compacting the hot slab during upkeep must not bypass the stub map's own
/// cooldown (`stubs_shrunk_at`).
#[test]
fn slab_compaction_does_not_bypass_stub_shrink_cooldown() -> TestResult {
    let mut shard = shard(RETENTION_MS)?;
    shard.upkeep.floor = 64;
    // First stub shrink sets `stubs_shrunk_at = Some(100_000)`.
    let first = stubbed(&mut shard, ("s1", 6_000))?;
    expire(&mut shard, &first)?;
    shard.upkeep(100_000);
    assert!(shard.records.stub_capacity() <= 64);

    // Second stub burst expires while cooldown is still active; meanwhile grow
    // and drain hot flows so slab compaction IS eligible (first compaction).
    let second = stubbed(&mut shard, ("s2", 6_000))?;
    expire(&mut shard, &second)?;
    let stubs_before = shard.records.stub_capacity();
    assert!(stubs_before >= 1_000);

    let hot_keys = burst(&mut shard, ("hot", 300), true)?;
    for (part, id) in &hot_keys[..299] {
        let key = super::super::super::flow_key(part.clone(), id.clone());
        let _ = shard.records.take(&key);
    }
    shard.upkeep(102_000);
    assert_eq!(
        shard.records.stub_capacity(),
        stubs_before,
        "slab compaction must not shrink stubbed during stub cooldown"
    );
    Ok(())
}

/// After many transient partitions expire, `prune_indexes` shrinks the outer
/// maps and partition table instead of keeping peak hash capacities forever.
#[test]
fn prune_indexes_shrinks_oversized_outer_maps_and_partitions() -> TestResult {
    let mut shard = shard(RETENTION_MS)?;
    let mut keys = Vec::new();
    for idx in 0..1_500_u32 {
        let part = Partition::Named(format!("ephemeral-tenant-{idx}").into_bytes());
        let id = format!("flow-{idx}");
        super::finish(&mut shard, &part, &id)?;
        keys.push((part, id.into_bytes()));
    }
    expire(&mut shard, &keys)?;
    shard.prune_empty_indexes();
    assert_eq!(shard.partitions.len(), 0);
    assert!(
        shard.partitions.capacity() <= 64,
        "partitions capacity {} stayed oversized",
        shard.partitions.capacity()
    );
    assert!(
        shard.catalog.capacity() <= 64,
        "catalog capacity {} stayed oversized",
        shard.catalog.capacity()
    );
    Ok(())
}

/// A cold-writer wakeup (`settle_cold_wake`) settles cold work and drops stale
/// cold file handles without running idle slab/stub compaction (`upkeep`).
#[test]
fn settle_cold_wake_does_not_run_upkeep_compaction() -> TestResult {
    let mut shard = shard(RETENTION_MS)?;
    let keys = stubbed(&mut shard, ("burst", 6_000))?;
    expire(&mut shard, &keys)?;
    let before = shard.records.stub_capacity();
    super::super::super::super::driver::settle_cold_wake(&mut shard);
    assert_eq!(
        shard.records.stub_capacity(),
        before,
        "cold wake must not invoke upkeep compaction"
    );
    assert_eq!(shard.upkeep_counts(), (0, 0));
    Ok(())
}
