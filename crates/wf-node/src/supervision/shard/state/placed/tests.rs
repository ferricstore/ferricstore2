//! A logged after-image that names the value a Flow has (ADR-029), applied
//! on a member that has the Flow on disk already. Demotion is each
//! member's own (a finished Flow becomes a stub once its member's cold
//! writer answered), so a follower, or a member that installed a snapshot,
//! may hold a finished Flow cold while the leader, still holding it with
//! its payload placed, logs an after-image naming that payload (a rewind
//! keeps the value as it is).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use wf_application::commands::queue::Partition;
use wf_domain::workflow::{FlowValue, Outcome, ValueSlot};
use wf_storage::cold::{ColdQueue, ColdStore};

use super::super::super::command::Logged;
use super::super::super::image::{self, Kept};
use super::super::records::Placed;
use super::super::{ShardState, flow_key};

mod collision;
mod counted;
mod short;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Above the largest value a read returns inline (64 KiB).
const BIG: usize = 100_000;
/// Long enough for the cold writer to answer.
const SETTLE: Duration = Duration::from_secs(30);

static NEXT: AtomicU64 = AtomicU64::new(0);

/// A shard on cold files of its own (the store makes their directory)
/// whose big values go to disk at the end of their round.
fn shard() -> TestResult<ShardState> {
    shard_waiting(Duration::ZERO)
}

/// One whose big values wait for `delay` before they do.
fn shard_waiting(delay: Duration) -> TestResult<ShardState> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let directory = std::env::temp_dir().join(format!(
        "wf-placed-{}-{nanos}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let store = ColdStore::open(&directory).map_err(|error| format!("{error:?}"))?;
    let queue = Arc::new(ColdQueue::spawn(&store).map_err(|error| format!("{error:?}"))?);
    Ok(ShardState::new(60_000, (store, queue, (16 * 1024, delay))))
}

#[test]
fn an_after_image_naming_a_value_finds_it_in_a_flow_this_member_has_on_disk() -> TestResult {
    let mut shard = shard()?;
    let partition = Partition::parse(b"p");
    let id = b"f".to_vec();
    let key = flow_key(partition.clone(), id.clone());
    let payload = b"payload:".repeat(BIG / 8 + 1);
    let create = Logged::Create {
        now: 1,
        partition: partition.clone(),
        id: id.clone(),
        flow_type: b"jobs".to_vec(),
        state: b"queued".to_vec(),
        run_at: None,
        payload: Some(payload.clone()),
        priority: 0,
    };
    assert_eq!(shard.apply(&create), Ok(Outcome::Changed));
    let claim = Logged::Claim {
        now: 2,
        partition: partition.clone(),
        id: id.clone(),
        expected_state: b"queued".to_vec(),
        worker: b"w".to_vec(),
        token: b"t".to_vec(),
        lease_ms: 60_000,
        reclaim: false,
    };
    assert_eq!(shard.apply(&claim), Ok(Outcome::Changed));
    shard.cool();
    shard.settle_cold(SETTLE);
    assert!(
        matches!(
            shard.current_value((&partition, &id), ValueSlot::Payload),
            Some(FlowValue::OnDisk(_))
        ),
        "the running Flow's payload was placed"
    );
    let fence = shard.hot(&key).ok_or("no Flow")?.record.fence().get();
    let complete = Logged::Complete {
        now: 3,
        partition: partition.clone(),
        id: id.clone(),
        token: b"t".to_vec(),
        fence,
        result: Some(b"done".to_vec()),
    };
    assert_eq!(shard.apply(&complete), Ok(Outcome::Changed));
    // The after-image a leader still holding the Flow logs: it names the
    // payload on disk as the value the Flow has.
    let entry = shard.hot(&key).ok_or("no Flow")?;
    let image = image::encode_one(
        &partition,
        &id,
        entry.priority,
        (&entry.record, entry.meta.as_deref(), None),
        Kept::Unlogged(shard.cold_store(), None),
    )
    .ok_or("not encoded")?;
    // This member has the finished Flow on disk by then.
    shard.cool();
    shard.settle_cold(SETTLE);
    assert!(
        matches!(shard.records.get(&key), Some(Placed::Cold(_))),
        "this member demoted the finished Flow"
    );
    let put = Logged::Put {
        partition: partition.clone(),
        image,
    };
    assert_eq!(shard.apply(&put), Ok(Outcome::Changed));
    let entry = shard
        .hot(&key)
        .ok_or("not in memory after the after-image")?;
    assert_eq!(
        entry.record.value(ValueSlot::Payload),
        Some(&FlowValue::Bytes(payload)),
        "the payload as the Flow had it"
    );
    Ok(())
}
