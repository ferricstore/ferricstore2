//! Idle upkeep prunes the index's empty postings and the catalog's empty
//! buckets as a snapshot does: every `FLOW.STATS` and `FLOW.QUERY` answers as
//! the catalog walk of a shard that never pruned.

use super::differential::{cold_flows, compare_at, start, write_flows};
use super::{SETTLE, TestResult};

#[test]
fn idle_upkeep_prunes_postings_and_buckets_without_changing_an_answer() -> TestResult {
    let (mut indexed, mut reference) = (start(false)?, start(true)?);
    for shard in [&mut indexed, &mut reference] {
        shard.cool();
        shard.settle_cold(SETTLE);
    }
    assert!(
        cold_flows(&indexed) >= 10,
        "only {} cold",
        cold_flows(&indexed)
    );
    for shard in [&mut indexed, &mut reference] {
        write_flows(shard, (36, 48))?;
        while shard.sweep(9_000, 1_000).is_some() {}
    }
    // Only the indexed shard prunes, from idle, with its floors lowered.
    indexed.lower_upkeep_floors();
    indexed.upkeep(100_000);
    assert_eq!(indexed.upkeep_counts().1, 1, "pruned once");
    assert_eq!(reference.upkeep_counts(), (0, 0));
    let (stats, counts) = compare_at(&indexed, &reference, &[9_000])?;
    assert!(stats > 100, "the index answered only {stats} reads");
    assert!(counts > 5, "the index answered only {counts} COUNTs");
    indexed.check_type_bucket_invariants()?;
    indexed.check_slot_indexes()?;
    Ok(())
}
