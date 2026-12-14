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
