//! The index of preferred partitions (ADR-050) goes when no claim names its
//! partitions any more, and stays right when a partition's number is given
//! back and used again.

use wf_application::commands::queue::{ClaimFlows, Partition, Preference};

use super::super::super::super::command::RoundLog;
use super::super::super::ShardState;
use super::{
    RETENTION_MS, SETTLE, TestResult, checked, claim_request, claimed_ids, complete_all, expire,
    queued, shard,
};

const MINUTE_MS: u64 = 60_000;

fn preferring(limit: usize, name: &str) -> ClaimFlows {
    let mut request = claim_request(limit);
    request.prefer = Some(Box::new(Preference {
        partitions: vec![Partition::parse(name.as_bytes())],
        states: Vec::new(),
        window_ms: Preference::DEFAULT_WINDOW_MS,
        from_ms: None,
    }));
    request
}

fn claim(shard: &mut ShardState, now: u64, request: &ClaimFlows) -> Vec<Vec<u8>> {
    let limit = (request.limit, None);
    claimed_ids(&shard.claim_packed(now, request, limit, None, &mut RoundLog::default()))
}

#[test]
fn a_partition_no_claim_prefers_any_more_is_forgotten() -> TestResult {
    let mut shard = shard(RETENTION_MS)?;
    for (id, partition) in [("a1", "a"), ("b1", "b"), ("a2", "a"), ("b2", "b")] {
        queued(
            &mut shard,
            &Partition::parse(partition.as_bytes()),
            id,
            (10, None, 0),
        )?;
    }
    // A claim that prefers nothing keeps no index.
    assert_eq!(claim(&mut shard, 20, &claim_request(1)), [b"a1"]);
    assert_eq!(shard.preferred_pairs(), 0);
    assert_eq!(claim(&mut shard, 30, &preferring(1, "b")), [b"b1"]);
    assert_eq!(claim(&mut shard, 40, &preferring(1, "nobody")), [b"a2"]);
    assert_eq!(shard.preferred_pairs(), 1);
    shard.upkeep(9 * MINUTE_MS);
    assert_eq!(shard.preferred_pairs(), 1);
    // Naming it again starts the time over, also when it gives nothing.
    let mut none = preferring(1, "b");
    none.priority = Some(2);
    assert_eq!(
        claim(&mut shard, 9 * MINUTE_MS, &none),
        Vec::<Vec<u8>>::new()
    );
    shard.upkeep(18 * MINUTE_MS);
    assert_eq!(shard.preferred_pairs(), 1);
    shard.upkeep(19 * MINUTE_MS);
    assert_eq!(shard.preferred_pairs(), 0);
    checked(&shard)?;
    assert_eq!(
        claim(&mut shard, 19 * MINUTE_MS, &preferring(1, "b")),
        [b"b2"]
    );
    Ok(())
}

#[test]
fn a_number_given_back_and_used_again_keeps_the_index_right() -> TestResult {
    let mut shard = shard(RETENTION_MS)?;
    let mut gone = Vec::new();
    for number in 0..3 {
        let name = format!("gone-p{number}");
        let partition = Partition::parse(name.as_bytes());
        let id = format!("gone-{number}");
        queued(&mut shard, &partition, &id, (1, None, 0))?;
        let taken = shard.claim_packed(
            2,
            &preferring(1, &name),
            (1, None),
            None,
            &mut RoundLog::default(),
        );
        assert_eq!(claimed_ids(&taken), [id.as_bytes()]);
        complete_all(&mut shard, &taken, (3, &partition))?;
        gone.push((partition, id.into_bytes()));
    }
    assert_eq!(shard.preferred_pairs(), 3);
    shard.cool();
    shard.settle_cold(SETTLE);
    expire(&mut shard, &gone)?;
    shard.prune_empty_indexes();
    assert_eq!(shard.partitions.len(), 0);
    // The numbers go to other partitions, one of which a claim prefers.
    for (id, partition) in [("y1", "y"), ("x1", "x"), ("z1", "z"), ("x2", "x")] {
        let partition = Partition::parse(partition.as_bytes());
        queued(&mut shard, &partition, id, (100_000, None, 0))?;
        shard.check_preferred_index()?;
    }
    let taken = claim(&mut shard, 100_010, &preferring(2, "x"));
    assert_eq!(taken, [b"x1", b"x2"]);
    shard.check_preferred_index()?;
    checked(&shard)
}
