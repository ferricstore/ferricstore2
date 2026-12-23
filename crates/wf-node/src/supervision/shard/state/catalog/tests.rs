//! A shard numbers each partition its catalog holds; a partition none of
//! its Flows is in any more gives its number back at the next pruning, so
//! a shard that has seen many partitions keeps only the ones in use, as the
//! catalog keyed by partition did before numbering (perf review, 10 Dec).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use wf_application::commands::queue::{ClaimFlows, Partition};
use wf_domain::workflow::Outcome;
use wf_storage::cold::{ColdQueue, ColdStore};

use super::super::super::command::{Logged, RoundLog};
use super::super::{ShardState, flow_key};
use super::Catalog;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

static NEXT: AtomicU64 = AtomicU64::new(0);

fn shard() -> TestResult<ShardState> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let directory = std::env::temp_dir().join(format!(
        "wf-catalog-{}-{nanos}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let store = ColdStore::open(&directory).map_err(|error| format!("{error:?}"))?;
    let queue = Arc::new(ColdQueue::spawn(&store).map_err(|error| format!("{error:?}"))?);
    Ok(ShardState::new(
        60_000,
        (store, queue, (16 * 1024, Duration::ZERO)),
    ))
}

/// Creates, claims and completes Flow `id` in `partition` at time 1 to 3.
fn finish(shard: &mut ShardState, partition: &Partition, id: &[u8]) -> TestResult {
    let create = Logged::Create {
        now: 1,
        partition: partition.clone(),
        id: id.to_vec(),
        flow_type: b"jobs".to_vec(),
        state: b"queued".to_vec(),
        run_at: None,
        payload: None,
        priority: 0,
    };
    let claim = Logged::Claim {
        now: 2,
        partition: partition.clone(),
        id: id.to_vec(),
        expected_state: b"queued".to_vec(),
        worker: b"w".to_vec(),
        token: b"t".to_vec(),
        lease_ms: 60_000,
        reclaim: false,
    };
    let complete = Logged::Complete {
        now: 3,
        partition: partition.clone(),
        id: id.to_vec(),
        token: b"t".to_vec(),
        fence: 1,
        result: None,
    };
    for change in [create, claim, complete] {
        let outcome = shard.apply(&change);
        if outcome != Ok(Outcome::Changed) {
            return Err(format!("{change:?} decided {outcome:?}").into());
        }
    }
    Ok(())
}

#[test]
fn a_partition_no_flow_is_in_gives_its_number_back() -> TestResult {
    let mut shard = shard()?;
    let kept = Partition::parse(b"kept");
    finish(&mut shard, &kept, b"stays")?;
    let gone: Vec<Partition> = (0..100)
        .map(|at| Partition::parse(format!("order-{at}").as_bytes()))
        .collect();
    for partition in &gone {
        finish(&mut shard, partition, b"f")?;
    }
    let keys: Vec<(Partition, Vec<u8>)> = gone
        .iter()
        .map(|partition| (partition.clone(), b"f".to_vec()))
        .collect();
    let expire = Logged::Expire {
        now: 3 + 60_000,
        keys,
    };
    assert_eq!(shard.apply(&expire), Ok(Outcome::Changed));
    shard.prune_empty_indexes();
    assert!(
        gone.iter()
            .all(|partition| shard.partitions.lookup(partition).is_none()),
        "partitions with no Flow left are forgotten"
    );
    assert_eq!(shard.partitions.len(), 1, "only the partition in use stays");
    // A number given back serves the next new partition, and the catalog
    // finds that partition's Flows under it.
    let fresh = Partition::parse(b"fresh");
    finish(&mut shard, &fresh, b"new")?;
    let id = shard.partitions.lookup(&fresh).ok_or("not numbered")?;
    assert_eq!(shard.partitions.get(id), Some(&fresh));
    let kept_id = shard.partitions.lookup(&kept).ok_or("kept lost")?;
    assert_eq!(shard.partitions.get(kept_id), Some(&kept));
    let catalogued: Vec<u32> = shard.catalog.keys().map(|(_, _, part)| *part).collect();
    assert!(catalogued.contains(&id) && catalogued.contains(&kept_id));
    Ok(())
}

/// Creates a queued Flow at time `now` in `partition`.
fn create_queued(shard: &mut ShardState, partition: &Partition, id: &[u8], now: u64) -> TestResult {
    let outcome = shard.apply(&Logged::Create {
        now,
        partition: partition.clone(),
        id: id.to_vec(),
        flow_type: b"jobs".to_vec(),
        state: b"queued".to_vec(),
        run_at: None,
        payload: Some(b"p".to_vec()),
        priority: 0,
    });
    if outcome != Ok(Outcome::Changed) {
        return Err(format!("create decided {outcome:?}").into());
    }
    Ok(())
}

#[test]
fn compacting_a_burst_relocates_live_queue_slots_without_stale_ids() -> TestResult {
    let mut shard = shard()?;
    let partition = Partition::Auto(0);
    // Burst of 200 Flows: first 190 finish and expire; last 10 remain queued
    // at high slab slots near the tail.
    let mut expire_keys = Vec::with_capacity(190);
    for idx in 0_u32..190 {
        let id = format!("done-{idx:03}").into_bytes();
        finish(&mut shard, &partition, &id)?;
        expire_keys.push((partition.clone(), id));
    }
    for idx in 0_u32..10 {
        let id = format!("live-{idx:03}").into_bytes();
        create_queued(&mut shard, &partition, &id, 10)?;
    }
    let expired = shard.apply(&Logged::Expire {
        now: 3 + 60_000,
        keys: expire_keys,
    });
    assert_eq!(expired, Ok(Outcome::Changed));
    assert!(shard.records.slab_free_len() >= 180);
    shard.prune_empty_indexes();
    assert_eq!(shard.records.slab_free_len(), 0);
    assert!(
        shard.records.slab_capacity() < 64,
        "slab capacity stayed {}",
        shard.records.slab_capacity()
    );
    // All 10 relocated live Flows remain claimable via claim_packed (using the
    // updated SlotIds in `queues`) and completable end-to-end.
    let request = ClaimFlows {
        flow_type: b"jobs".to_vec(),
        states: vec![b"queued".to_vec()],
        worker: b"worker-1".to_vec(),
        lease_ms: 30_000,
        limit: 10,
        reclaim: None,
        priority: None,
        partitions: None,
        any_partition: true,
        prefer: None,
        block_ms: None,
        cancellation: None,
        now_ms: None,
        records: None,
        governance: wf_application::commands::queue::ClaimGovernance::default(),
    };
    let mut log = RoundLog::default();
    let claimed = shard.claim_packed(100, &request, (10, None), None, &mut log);
    assert_eq!(claimed.len(), 10);
    // Verify per-bucket leased counter matches `FLOW.INFO` while 10 Flows are
    // leased in `partition` and drops back to 0 once they complete.
    let info_read = wf_application::commands::flow::info::Read {
        flow_type: b"jobs".to_vec(),
        scope: wf_application::commands::flow::info::Scope::Partition(partition.clone()),
        kind: wf_application::commands::flow::info::Kind::Info,
    };
    let during = shard.tally(&info_read, 100);
    assert_eq!(
        during,
        wf_application::commands::flow::info::Tally::Info {
            states: [0, 10, 0, 0, 0],
            inflight: 10,
        }
    );
    let mut ids: Vec<Vec<u8>> = Vec::with_capacity(10);
    for item in &claimed.items {
        let id = item.id.slice(&claimed.data).to_vec();
        let token = item.lease_token.slice(&claimed.data).to_vec();
        ids.push(id.clone());
        let outcome = shard.apply(&Logged::Complete {
            now: 101,
            partition: partition.clone(),
            id,
            token,
            fence: item.fence,
            result: Some(b"ok".to_vec()),
        });
        assert_eq!(outcome, Ok(Outcome::Changed));
    }
    ids.sort();
    let expected: Vec<Vec<u8>> = (0_u32..10)
        .map(|idx| format!("live-{idx:03}").into_bytes())
        .collect();
    assert_eq!(ids, expected);
    assert_eq!(shard.ready(), 0);
    assert_eq!(shard.leased(), 0);
    let after = shard.tally(&info_read, 101);
    assert_eq!(
        after,
        wf_application::commands::flow::info::Tally::Info {
            states: [0, 0, 10, 0, 0],
            inflight: 0,
        }
    );
    Ok(())
}

const TYPE: u32 = 1;
const PART: u32 = 7;
const STATES: u32 = 16;

/// Puts one Flow in the bucket `(TYPE, state, PART)`, so the bucket lists
/// learn it in the order `state` is first used.
fn put(catalog: &mut Catalog, state: u32) {
    let key = flow_key(Partition::Auto(0), state.to_be_bytes().to_vec());
    catalog.insert((TYPE, state, PART), (1, u64::from(state)), key);
}

/// Takes that Flow out again, leaving the bucket empty.
fn take(catalog: &mut Catalog, state: u32) {
    catalog.remove(&(TYPE, state, PART), &(1, u64::from(state)));
}

fn by_part(states: &[u32]) -> Vec<(u32, u32)> {
    states.iter().map(|&state| (TYPE, state)).collect()
}

fn by_type(states: &[u32]) -> Vec<(u32, u32)> {
    states.iter().map(|&state| (state, PART)).collect()
}

/// A leader that prunes while it idles must list its buckets in the order
/// they were made, as one that never pruned does: `schedules()` and the
/// fork's `group_keys` read these lists unsorted. The buckets are hashed
/// with a seed drawn per process, so a rebuild from them differs at random,
/// and the check repeats on fresh catalogs.
#[test]
fn pruning_keeps_the_bucket_lists_in_creation_order() {
    let emptied = [0, 3, 4, 9, 15];
    let kept: Vec<u32> = (0..STATES).filter(|s| !emptied.contains(s)).collect();
    for round in 0..20 {
        let mut catalog = Catalog::default();
        for state in 0..STATES {
            put(&mut catalog, state);
        }
        // A bucket of another type and partition, emptied: its lists go.
        let other = flow_key(Partition::Auto(0), b"other".to_vec());
        catalog.insert((2, 100, 8), (1, 99), other);
        catalog.remove(&(2, 100, 8), &(1, 99));
        for &state in &emptied {
            take(&mut catalog, state);
        }
        catalog.prune_empty();
        assert_eq!(catalog.part_buckets(PART), by_part(&kept), "round {round}");
        assert_eq!(catalog.type_buckets(TYPE), by_type(&kept), "round {round}");
        assert!(catalog.part_buckets(8).is_empty() && catalog.type_buckets(2).is_empty());
        assert_eq!(catalog.by_part.len(), 1, "an emptied key leaves its map");
        assert_eq!(catalog.by_type.len(), 1, "an emptied key leaves its map");
        assert_eq!(catalog.bucket_count(), kept.len());
        // A pruned bucket comes back at the end, once; a bucket that stayed
        // is not listed again.
        put(&mut catalog, 3);
        put(&mut catalog, kept[0]);
        let mut expected = kept.clone();
        expected.push(3);
        assert_eq!(
            catalog.part_buckets(PART),
            by_part(&expected),
            "round {round}"
        );
        assert_eq!(
            catalog.type_buckets(TYPE),
            by_type(&expected),
            "round {round}"
        );
        // A second prune with nothing empty changes nothing.
        catalog.prune_empty();
        assert_eq!(
            catalog.part_buckets(PART),
            by_part(&expected),
            "round {round}"
        );
        assert_eq!(
            catalog.type_buckets(TYPE),
            by_type(&expected),
            "round {round}"
        );
    }
}

#[test]
fn pruning_a_catalog_of_empty_buckets_leaves_nothing() {
    let mut catalog = Catalog::default();
    for state in 0..STATES {
        put(&mut catalog, state);
    }
    for state in 0..STATES {
        take(&mut catalog, state);
    }
    catalog.prune_empty();
    assert_eq!(catalog.bucket_count(), 0);
    assert!(catalog.by_part.is_empty() && catalog.by_type.is_empty());
    assert_eq!(catalog.part_buckets(PART), []);
    assert_eq!(catalog.type_buckets(TYPE), []);
}
