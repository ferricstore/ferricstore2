//! Every way a shard compacts leaves each queue slot on its own Flow.

use wf_application::commands::queue::Partition;

use super::super::super::ShardState;
use super::{
    RETENTION_MS, SETTLE, TestResult, apply, burst, checked, claim_request, ensure, expire, queued,
    shard,
};
use crate::supervision::shard::command::{DeltaLogged, Logged, RoundLog};

/// A mix of queued (all priorities), scheduled and running Flows, whose
/// leases some were extended, above a block of Flows that then expire.
fn mixed(shard: &mut ShardState) -> TestResult {
    let partitions = [
        Partition::Auto(0),
        Partition::parse(b"a"),
        Partition::parse(b"b"),
    ];
    let keys = burst(shard, ("done", 900), false)?;
    for number in 0..300_u32 {
        let slot = usize::try_from(number % 3)?;
        let partition = partitions.get(slot).ok_or("partition")?;
        let run_at = (number % 5 == 0).then_some(1_000_000 + u64::from(number));
        let priority = u8::try_from(number % 3)?;
        queued(
            shard,
            partition,
            &format!("f{number}"),
            (10, run_at, priority),
        )?;
    }
    let mut log = RoundLog::default();
    let claimed = shard.claim_packed(100, &claim_request(120), (120, None), None, &mut log);
    ensure(claimed.items.len() == 120, "the claim took 120 Flows")?;
    for item in claimed.items.iter().step_by(2) {
        let id = item.id.slice(&claimed.data).to_vec();
        let number = String::from_utf8(id.clone())?
            .trim_start_matches('f')
            .parse::<usize>()?;
        let extend = DeltaLogged::ExtendLease {
            now: 110,
            partition: partitions.get(number % 3).ok_or("partition")?.clone(),
            id,
            token: item.lease_token.slice(&claimed.data).to_vec(),
            fence: item.fence,
            lease_ms: 90_000,
        };
        apply(shard, &Logged::Delta(extend))?;
    }
    expire(shard, &keys)
}

/// Every way a shard compacts leaves each queue slot on its own Flow, for
/// Flows queued, scheduled, and running with a lease extended.
#[test]
fn slot_indexes_are_consistent_after_every_compaction_variant() -> TestResult {
    for snapshot_path in [false, true] {
        let mut shard = shard(RETENTION_MS)?;
        shard.upkeep.floor = 64;
        mixed(&mut shard)?;
        shard.cool();
        shard.settle_cold(SETTLE);
        shard.records.shrink();
        checked(&shard)?;
        let before = shard.records.slab_capacity();
        if snapshot_path {
            shard.prune_empty_indexes();
        } else {
            shard.upkeep(100_000);
            assert_eq!(shard.upkeep.compactions, 1);
        }
        assert!(shard.records.slab_capacity() < before);
        checked(&shard)?;
        // The running Flows come back as the expired leases they are, the
        // extended ones not before their later deadline.
        let mut log = RoundLog::default();
        let mut request = claim_request(1_000);
        request.states = vec![b"running".to_vec()];
        let early = shard.claim_packed(50_000, &request, (1_000, None), None, &mut log);
        assert_eq!(early.items.len(), 60, "unextended leases ran out");
        checked(&shard)?;
        let late = shard.claim_packed(300_000, &request, (1_000, None), None, &mut log);
        // The 60 reclaimed at 50,000 ran out again, with the 60 extended.
        assert_eq!(late.items.len(), 120, "extended leases ran out");
        checked(&shard)?;
    }
    Ok(())
}
