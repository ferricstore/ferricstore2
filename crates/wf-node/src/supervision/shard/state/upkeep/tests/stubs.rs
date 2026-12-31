//! Upkeep gives back the map of stubs that a burst of finished Flows left
//! when their retention ran out (ADR-025 addendum, 1.3-S): expiry removes the
//! stubs but never gave the map their room.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tracing::Level;
use tracing_subscriber::layer::{Context, SubscriberExt};
use wf_application::commands::flow::{self, Term};
use wf_application::commands::queue::Partition;
use wf_storage::cold::Location;

use super::super::super::super::command::Logged;
use super::super::super::cold::answer::{self, Answer};
use super::super::super::cold::seen;
use super::super::super::{Map, ShardState, flow_key};
use super::super::shrink_map;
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
    deleted(&shard, location.file)?;
    // The shard is idle: no read comes to look for the file the stubs left.
    shard.upkeep(100_000);
    let open = shard.cold.reader.borrow().open_files();
    assert_eq!(open, 0, "the reader still holds {open} deleted files");
    Ok(())
}

/// Waits, up to 10 s, until the store deleted `file`. It deletes a file
/// once its writer is sealed and no stub of it is left, and the cold queue's
/// thread seals a past hour's writer only after it answered the settle: the
/// stubs may expire before that, and the file then goes at the seal.
fn deleted(shard: &ShardState, file: u64) -> TestResult {
    let store = shard.cold.handles().0;
    let start = Instant::now();
    while store.files()?.contains(&file) {
        if start.elapsed() > Duration::from_secs(10) {
            return Err(format!("the store did not delete file {file}").into());
        }
        std::thread::sleep(Duration::from_millis(1));
    }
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

/// Tombstones in hashbrown depress `HashMap::capacity()` (`len + growth_left`)
/// even while the backing table holds thousands of buckets. `shrink_map` must
/// still reclaim the oversized backing table when `capacity()` looks small.
///
/// How many tombstones a removal leaves depends on the SIMD group width (16 on
/// x86-64, 8 on aarch64), so the test asserts only what a shrunk table gives,
/// which is exact on every platform: a table kept at 4,096 buckets fails it
/// whatever its tombstones (rehashed in place by the `reserve`, or left with a
/// `capacity()` above 1,792).
#[test]
fn shrink_map_reclaims_tombstone_filled_table_whose_capacity_looks_small() {
    // Case 1: 500 entries left on a 4,096-bucket table filled near 7/8 load
    // (3,580 of 3,584). `shrink_map` asks for 1,000 slots: 2,048 buckets,
    // `capacity()` 1,792 and room for 1,292 more without growing.
    let mut map: Map<u32, u32> = Map::default();
    for key in 0..3_580_u32 {
        map.insert(key, key);
    }
    let peak = map.capacity();
    assert!(peak >= 3_580, "expected 4,096-bucket table, got {peak}");
    for key in 500..3_580_u32 {
        map.remove(&key);
    }
    shrink_map(&mut map);
    // A 4,096-bucket table with fewer than 1,292 free slots (tombstones)
    // rehashes in place here, back to `capacity()` 3,584; one with more
    // already shows over 1,792.
    map.reserve(1_292);
    assert!(
        map.capacity() <= 1_792,
        "non-empty tombstone table stayed oversized after shrink_map: capacity {}",
        map.capacity()
    );

    // Case 2: empty map (`len == 0`) on a 4,096-bucket table. At `len == 0`,
    // `shrink_map` must free the table completely (`capacity() == 0`) even
    // when tombstones depressed `capacity()`.
    let mut empty: Map<u32, u32> = Map::default();
    for key in 0..3_580_u32 {
        empty.insert(key, key);
    }
    for key in 0..3_580_u32 {
        empty.remove(&key);
    }
    shrink_map(&mut empty);
    assert_eq!(
        empty.capacity(),
        0,
        "empty map must free its backing allocation on shrink_map"
    );
}

struct WarnCounter(Arc<AtomicUsize>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for WarnCounter {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        if *event.metadata().level() == Level::WARN {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Cold stub locations beyond `u32::MAX` must log at most one warning per cold
/// file rather than once per Flow.
#[test]
fn overflowed_cold_location_warns_once_per_file() -> TestResult {
    let mut shard = shard(RETENTION_MS)?;
    let warns = Arc::new(AtomicUsize::new(0));
    let subscriber = tracing_subscriber::registry().with(WarnCounter(Arc::clone(&warns)));
    let (overflow, part) = (u64::from(u32::MAX) + 1, Partition::Named(b"ov".to_vec()));
    super::finish(&mut shard, &part, "hot-1")?;
    let acks: Vec<seen::Ack> = (0..4_u64)
        .map(|seq| seen::Ack {
            key: flow_key(part.clone(), b"hot-1".to_vec()),
            seen: seen::Seen {
                version: 3,
                removal: 100,
                ..seen::Seen::default()
            },
            location: Location {
                file: 9,
                offset: overflow + seq * 32,
                length: 16,
            },
        })
        .collect();
    tracing::subscriber::with_default(subscriber, || {
        for (file, count) in [(7_u64, 5_u64), (8, 3)] {
            for seq in 0..count {
                let loc = Location {
                    file,
                    offset: overflow + seq * 32,
                    length: 16,
                };
                assert!(
                    shard
                        .stub(loc, (b"job", b"completed"), (1, seq, 0, 100), (1, 1))
                        .is_none()
                );
            }
        }
        shard.cold.demote.clear();
        shard.cold.in_flight = shard.cold.in_flight.saturating_add(1);
        let held = answer::HeldAnswer::new(Arc::clone(&shard.cold.store), Answer::Cold(acks), 0);
        assert!(shard.cold.acks.0.send(held).is_ok());
        shard.cool();
    });
    assert_eq!(warns.load(Ordering::Relaxed), 3);
    assert!(
        shard
            .records
            .hot_key(&flow_key(part, b"hot-1".to_vec()))
            .is_some()
    );
    Ok(())
}

/// `overdue` only checks `hot_key`: live Flows with `max_active_ms` stay hot
/// and report overdue past their deadline, while terminal Flows (even after
/// cooling to cold stubs and warming back) have no deadline and never report
/// overdue.
#[test]
fn overdue_checks_live_hot_flows_and_ignores_terminal_flows() -> TestResult {
    let mut shard = shard(RETENTION_MS)?;
    let part = Partition::Named(b"p1".to_vec());
    for id in ["live", "done"] {
        let cmd = flow::parse(
            "FLOW.CREATE",
            &Term::Map(vec![
                (b"id".to_vec(), Term::text(id)),
                (b"type".to_vec(), Term::text("jobs")),
                (b"state".to_vec(), Term::text("queued")),
                (b"partition_key".to_vec(), Term::text("p1")),
                (b"max_active_ms".to_vec(), Term::int(100)),
            ]),
        )?;
        shard.execute(10, cmd, part.clone()).0?;
    }
    let live_key = flow_key(part.clone(), b"live".to_vec());
    let done_key = flow_key(part.clone(), b"done".to_vec());
    assert!(!shard.overdue(&live_key, 100));
    assert!(shard.overdue(&live_key, 110));

    // Complete "done" before its deadline, cool it to a cold stub, then warm it
    // so it sits in `Placed::Warm` while `any_overdue(200)` is true via "live".
    let claim = Logged::Claim {
        now: 20,
        partition: part.clone(),
        id: b"done".to_vec(),
        expected_state: b"queued".to_vec(),
        worker: b"w1".to_vec(),
        token: b"t1".to_vec(),
        lease_ms: 60_000,
        reclaim: false,
    };
    super::apply(&mut shard, &claim)?;
    let complete = Logged::Complete {
        now: 30,
        partition: part,
        id: b"done".to_vec(),
        token: b"t1".to_vec(),
        fence: 1,
        result: None,
    };
    super::apply(&mut shard, &complete)?;
    shard.cool();
    shard.settle_cold(SETTLE);
    assert!(shard.any_overdue(200));
    assert!(!shard.overdue(&done_key, 200));
    shard.warm(&done_key)?;
    assert!(!shard.overdue(&done_key, 200));
    assert!(shard.overdue(&live_key, 200));
    Ok(())
}
