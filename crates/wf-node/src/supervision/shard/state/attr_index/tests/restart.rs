//! Restart and multi-attribute `AttrIndex` differential tests: verifies that
//! rebuilding postings from cold stubs on snapshot restore + WAL replay matches
//! both the pre-restart live shard and the catalog-walk reference shard, while
//! keeping non-indexed types zero-I/O and unreadable cold files safe.

use std::cell::RefCell;
use std::sync::Arc;

use wf_application::commands::flow::info::{Scope, StateFilter};
use wf_application::commands::flow::term::Term;
use wf_application::commands::queue::Partition;
use wf_storage::cold::ColdStore;

use super::super::super::super::image;
use super::super::super::ShardState;
use super::differential::{self, RETENTION_MS, cold_flows, compare_at, write_flows};
use super::{
    SETTLE, TestResult, apply_changed, claim_and_complete, create_flow, open_cold_store,
    query_count, shard_with_store, stats_count,
};

fn add_unindexed_plain(shard: &mut ShardState) -> TestResult {
    let p0 = Partition::parse(b"p0");
    for n in 0..4_u64 {
        let id = format!("plain-{n}");
        let at = 1_050 + n * 10;
        create_flow(
            shard,
            &p0,
            (&id, "plain", at),
            &[("region", Term::text("eu"))],
        )?;
        claim_and_complete(shard, &p0, &id, at + 2, Some(at + 4))?;
    }
    Ok(())
}

fn restore_from_snapshot(
    source: &mut ShardState,
    cold_store: Arc<ColdStore>,
    now: u64,
) -> TestResult<ShardState> {
    let captured = source
        .image(now, (1, None))
        .ok_or("snapshot capture returned None")?;
    let decoded = image::decode(&captured.image).ok_or("snapshot image decode failed")?;
    let mut fresh = shard_with_store(RETENTION_MS, cold_store)?;
    for (flow_type, generation, policy) in decoded.policies {
        fresh
            .restore_policy(&flow_type, generation, &policy)
            .map_err(|err| format!("restore_policy: {err:?}"))?;
    }
    for restored in decoded.records {
        fresh.restore(restored);
    }
    for (_, chunk) in &captured.chunks {
        let stubs = image::listed::decode_chunk(chunk).ok_or("stub chunk decode failed")?;
        for stub in stubs {
            if stub.removal >= decoded.listed.low
                && !decoded.listed.gone.contains(&(stub.removal, stub.location))
            {
                fresh
                    .restore_stub(stub)
                    .ok_or("restore_stub returned None")?;
            }
        }
    }
    Ok(fresh)
}

#[test]
fn snapshot_restore_rebuilds_attr_index_for_cold_stubs_and_matches_live_and_reference() -> TestResult
{
    let (mut live, mut reference) = (differential::start(false)?, differential::start(true)?);
    live.list_stubs();
    for shard in [&mut live, &mut reference] {
        add_unindexed_plain(shard)?;
        shard.cool();
        shard.settle_cold(SETTLE);
    }
    assert!(cold_flows(&live) >= 14);

    // Capture a real v18 snapshot + stub chunks and restore into a fresh shard.
    let store = Arc::clone(&live.cold.store);
    let mut restored = restore_from_snapshot(&mut live, store, 2_500)?;
    assert_eq!(cold_flows(&restored), cold_flows(&live));
    let orders_id = restored.names.lookup(b"orders").ok_or("orders id")?;
    let jobs_id = restored.names.lookup(b"jobs").ok_or("jobs id")?;
    let plain_id = restored.names.lookup(b"plain").ok_or("plain id")?;
    assert!(restored.attr_index.is_type_restored_cold(orders_id));
    assert!(restored.attr_index.is_type_restored_cold(jobs_id));
    assert!(restored.attr_index.is_type_restored_cold(plain_id));

    // Simulate post-snapshot WAL replay: expire early cold stubs before pack_indexes.
    let expired = live
        .sweep(3_080, 1_000)
        .ok_or("expected some expired cold Flows at 3080")?;
    apply_changed(&mut reference, &expired)?;
    apply_changed(&mut restored, &expired)?;

    // Finish replay as composition/replay.rs does: pack_indexes() -> go_live().
    restored.pack_indexes();
    restored.go_live();
    assert!(!restored.attr_index.is_type_restored_cold(orders_id));
    assert!(!restored.attr_index.is_type_restored_cold(jobs_id));
    // Non-indexed `plain` type skipped cold disk reads and stays safely marked.
    assert!(restored.attr_index.is_type_restored_cold(plain_id));

    let served_ref = compare_at(&restored, &reference, &[2_000, 3_200, 9_000])?;
    let _ = compare_at(&restored, &live, &[2_000, 3_200, 9_000])?;
    assert!(served_ref.0 > 300, "only {} STATS served", served_ref.0);
    assert!(served_ref.1 > 40, "only {} COUNTs served", served_ref.1);

    // Post-restart live writes and sweeps stay in lockstep too.
    for shard in [&mut live, &mut reference, &mut restored] {
        write_flows(shard, (36, 48))?;
        shard.cool();
        shard.settle_cold(SETTLE);
    }
    let served_after = compare_at(&restored, &reference, &[2_000, 3_200, 9_000])?;
    let _ = compare_at(&restored, &live, &[2_000, 3_200, 9_000])?;
    assert!(served_after.0 > 300);
    assert!(served_after.1 > 40);

    // Swap in an empty ColdStore to prove post-restart indexed STATS, multi-attr AND,
    // and multi-value IN COUNT answer with ZERO cold disk reads.
    let p0 = Partition::parse(b"p0");
    let want_stats = stats_count(
        &reference,
        Scope::Partition(p0.clone()),
        StateFilter::Any,
        ("region", Term::text("eu")),
        2_000,
    )?;
    let and_fql = "FROM runs WHERE partition_key = 'p0' AND type = 'orders' \
                   AND attribute.region = 'eu' AND attribute.score = 0 RETURN COUNT";
    let in_fql = "FROM runs WHERE partition_key = 'p0' AND type = 'orders' \
                  AND attribute.region IN ('eu', 'us') RETURN COUNT";
    let self_and_fql = "FROM runs WHERE partition_key = 'p0' AND type = 'orders' \
                        AND attribute.region = 'eu' AND attribute.region = 'us' RETURN COUNT";
    let want_and = query_count(&reference, &p0, and_fql, 2_000)?;
    let want_in = query_count(&reference, &p0, in_fql, 2_000)?;
    let want_self = query_count(&reference, &p0, self_and_fql, 2_000)?;

    restored.cold.reader = RefCell::new(open_cold_store("wf-restart-empty")?.reader_handle());
    assert_eq!(
        stats_count(
            &restored,
            Scope::Partition(p0.clone()),
            StateFilter::Any,
            ("region", Term::text("eu")),
            2_000,
        )?,
        want_stats
    );
    assert_eq!(query_count(&restored, &p0, and_fql, 2_000)?, want_and);
    assert_eq!(query_count(&restored, &p0, in_fql, 2_000)?, want_in);
    assert_eq!(query_count(&restored, &p0, self_and_fql, 2_000)?, want_self);
    assert!(want_in > 0 && want_self > 0);
    Ok(())
}

#[test]
fn unreadable_cold_file_during_restart_rebuild_falls_back_cleanly() -> TestResult {
    let mut live = differential::start(false)?;
    live.list_stubs();
    live.cool();
    live.settle_cold(SETTLE);
    assert!(cold_flows(&live) >= 10);

    // Restore snapshot against an empty ColdStore where cold files are missing.
    let missing_store = open_cold_store("wf-restart-missing-cold")?;
    let mut restored = restore_from_snapshot(&mut live, missing_store, 2_500)?;
    assert_eq!(cold_flows(&restored), cold_flows(&live));
    restored.pack_indexes();
    restored.go_live();

    let orders_id = restored.names.lookup(b"orders").ok_or("orders id")?;
    let jobs_id = restored.names.lookup(b"jobs").ok_or("jobs id")?;
    assert!(restored.attr_index.is_type_restored_cold(orders_id));
    assert!(restored.attr_index.is_type_restored_cold(jobs_id));
    Ok(())
}
