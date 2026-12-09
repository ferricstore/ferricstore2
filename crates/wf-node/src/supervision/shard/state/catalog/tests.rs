//! A shard numbers each partition its catalog holds; a partition none of
//! its Flows is in any more gives its number back at the next pruning, so
//! a shard that has seen many partitions keeps only the ones in use, as the
//! catalog keyed by partition did before numbering (perf review, 10 Dec).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use wf_application::commands::queue::Partition;
use wf_domain::workflow::Outcome;
use wf_storage::cold::{ColdQueue, ColdStore};

use super::super::super::command::Logged;
use super::super::ShardState;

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
