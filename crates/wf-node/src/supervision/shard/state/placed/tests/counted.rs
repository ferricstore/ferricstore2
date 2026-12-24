//! The bytes of values on disk that Flows in memory have there (ADR-054):
//! each is written once more as its Flow finishes.

use wf_application::commands::queue::Partition;

use super::{BIG, Logged, SETTLE, TestResult, shard};

#[test]
fn values_on_disk_are_counted_until_their_flows_are_there_whole() -> TestResult {
    let mut shard = shard()?;
    let big = u64::try_from(BIG)?;
    let partition = Partition::Auto(1);
    for id in [b"a", b"b"] {
        shard.apply(&Logged::Create {
            now: 1,
            partition: partition.clone(),
            id: id.to_vec(),
            flow_type: b"jobs".to_vec(),
            state: b"queued".to_vec(),
            run_at: None,
            payload: Some(vec![7; BIG]),
            priority: 0,
        })?;
    }
    assert_eq!(shard.cold_store().value_bytes(), 0, "they are in memory");
    shard.cool();
    shard.settle_cold(SETTLE);
    let there = shard.cold_store().value_bytes();
    assert!((2 * big..2 * big + 1_000).contains(&there), "{there}");
    shard.apply(&Logged::Claim {
        now: 2,
        partition: partition.clone(),
        id: b"a".to_vec(),
        expected_state: b"queued".to_vec(),
        worker: b"w".to_vec(),
        token: b"t".to_vec(),
        lease_ms: 60_000,
        reclaim: false,
    })?;
    shard.apply(&Logged::Complete {
        now: 3,
        partition,
        id: b"a".to_vec(),
        token: b"t".to_vec(),
        fence: 1,
        result: None,
    })?;
    shard.cool();
    shard.settle_cold(SETTLE);
    let left = shard.cold_store().value_bytes();
    assert!((big..big + 1_000).contains(&left), "{left}");
    Ok(())
}
