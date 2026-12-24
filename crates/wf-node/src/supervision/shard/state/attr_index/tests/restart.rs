//! Restart and incremental `AttrIndex` rebuild differential tests: verifies
//! zero cold reads before `go_live()`, full query parity at every half-rebuilt
//! intermediate batch (including mid-rebuild live writes and sweeps), bounded
//! `REBUILD_BATCH` stepping, zero-I/O skip for non-indexed types, and clean
//! fallback on unreadable cold files.

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;

use wf_application::commands::flow::info::{Scope, StateFilter};
use wf_application::commands::flow::term::Term;
use wf_application::commands::queue::Partition;
use wf_storage::cold::{ColdStore, Location};

use super::super::super::super::image;
use super::super::super::{Key, ShardState};
use super::super::rebuild::REBUILD_BATCH;
use super::differential::{self, RETENTION_MS, cold_flows, compare_at, write_flows};
use super::{
    SETTLE, TestResult, apply_changed, claim_and_complete, create_flow, open_cold_store,
    query_count, set_indexed_policy, shard_with_store, stats_count,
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
    let (bytes, captured) = source
        .image(now, (1, None), u64::MAX)
        .ok_or("snapshot capture returned None")?;
    let decoded = image::whole::decode(&bytes).ok_or("snapshot image decode failed")?;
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

/// A stub keeps its file and offset in 32 bits (ADR-026): every Flow a
/// restart restores names the exact place the live shard had.
#[test]
fn a_stub_survives_a_restart_with_its_exact_location() -> TestResult {
    let mut live = differential::start(false)?;
    live.list_stubs();
    add_unindexed_plain(&mut live)?;
    live.cool();
    live.settle_cold(SETTLE);
    assert!(cold_flows(&live) >= 14);

    let store = Arc::clone(&live.cold.store);
    let restored = restore_from_snapshot(&mut live, store, 2_500)?;
    let places = |shard: &ShardState| -> HashMap<Key, Location> {
        shard
            .records
            .stubs()
            .map(|(key, stub)| (key.clone(), stub.location()))
            .collect()
    };
    let (before, after) = (places(&live), places(&restored));
    assert!(before.len() >= 14);
    assert_eq!(before, after);
    Ok(())
}

#[test]
fn startup_does_no_cold_reads_before_go_live() -> TestResult {
    let mut live = differential::start(false)?;
    live.list_stubs();
    add_unindexed_plain(&mut live)?;
    live.cool();
    live.settle_cold(SETTLE);
    assert!(cold_flows(&live) >= 14);

    // Restore snapshot against an EMPTY ColdStore (zero `.cold` files on disk)
    // and run full startup (`restore_stub` + WAL replay + `pack_indexes`).
    let empty_store = open_cold_store("wf-restart-zero-startup-io")?;
    let mut restored = restore_from_snapshot(&mut live, empty_store, 2_500)?;
    if let Some(expired) = live.sweep(3_080, 1_000) {
        apply_changed(&mut restored, &expired)?;
    }
    restored.pack_indexes();

    let orders_id = restored.names.lookup(b"orders").ok_or("orders id")?;
    let jobs_id = restored.names.lookup(b"jobs").ok_or("jobs id")?;
    let plain_id = restored.names.lookup(b"plain").ok_or("plain id")?;

    // Before go_live(): no rebuild runs and every restored type stays marked.
    assert!(!restored.needs_attr_rebuild());
    assert!(!restored.step_attr_rebuild());
    assert!(restored.attr_index.is_type_restored_cold(orders_id));
    assert!(restored.attr_index.is_type_restored_cold(jobs_id));
    assert!(restored.attr_index.is_type_restored_cold(plain_id));

    // Attach the real ColdStore only AFTER pack_indexes and go_live(): if
    // startup had attempted any cold read earlier, rebuild would have aborted.
    restored.cold.reader = RefCell::new(live.cold.store.reader_handle());
    restored.go_live();
    assert!(restored.needs_attr_rebuild());
    while restored.step_attr_rebuild() {}

    assert!(!restored.needs_attr_rebuild());
    assert!(!restored.attr_index.is_type_restored_cold(orders_id));
    assert!(!restored.attr_index.is_type_restored_cold(jobs_id));
    assert!(restored.attr_index.is_type_restored_cold(plain_id));
    Ok(())
}

#[test]
fn snapshot_restore_incremental_rebuild_matches_live_and_reference_throughout() -> TestResult {
    let (mut live, mut reference) = (differential::start(false)?, differential::start(true)?);
    live.list_stubs();
    for shard in [&mut live, &mut reference] {
        add_unindexed_plain(shard)?;
        shard.cool();
        shard.settle_cold(SETTLE);
    }
    assert!(cold_flows(&live) >= 14);

    let store = Arc::clone(&live.cold.store);
    let mut restored = restore_from_snapshot(&mut live, store, 2_500)?;
    assert_eq!(cold_flows(&restored), cold_flows(&live));
    let orders_id = restored.names.lookup(b"orders").ok_or("orders id")?;
    let jobs_id = restored.names.lookup(b"jobs").ok_or("jobs id")?;
    let plain_id = restored.names.lookup(b"plain").ok_or("plain id")?;

    // Post-snapshot WAL replay before pack_indexes -> go_live.
    let expired = live
        .sweep(3_080, 1_000)
        .ok_or("expected some expired cold Flows at 3080")?;
    apply_changed(&mut reference, &expired)?;
    apply_changed(&mut restored, &expired)?;

    restored.pack_indexes();
    assert!(!restored.needs_attr_rebuild());
    restored.go_live();
    assert!(restored.needs_attr_rebuild());

    // Step 1: only 2 stubs rebuilt — type is half-rebuilt and must still use
    // catalog fallback while staying 100% consistent with live & reference.
    assert!(restored.step_attr_rebuild_batch(2));
    assert!(restored.needs_attr_rebuild());
    assert!(
        restored.attr_index.is_type_restored_cold(orders_id)
            || restored.attr_index.is_type_restored_cold(jobs_id)
    );
    let _ = compare_at(&restored, &reference, &[2_000, 3_200, 9_000])?;
    let _ = compare_at(&restored, &live, &[2_000, 3_200, 9_000])?;

    // Apply live writes + cold sweeps MID-REBUILD (exercising live creates,
    // cools, and expirations of both rebuilt and not-yet-rebuilt cold stubs).
    for shard in [&mut live, &mut reference, &mut restored] {
        write_flows(shard, (36, 42))?;
        shard.cool();
        shard.settle_cold(SETTLE);
    }
    if let Some(mid_expired) = live.sweep(3_160, 1_000) {
        apply_changed(&mut reference, &mid_expired)?;
        apply_changed(&mut restored, &mid_expired)?;
    }
    let _ = compare_at(&restored, &reference, &[2_000, 3_200, 9_000])?;
    let _ = compare_at(&restored, &live, &[2_000, 3_200, 9_000])?;

    // Step through every remaining small batch, verifying parity at each step.
    let mut steps = 1_usize;
    while restored.step_attr_rebuild_batch(2) {
        steps = steps.saturating_add(1);
        let _ = compare_at(&restored, &reference, &[2_000, 3_200])?;
    }
    assert!(
        steps >= 4,
        "expected incremental multi-step rebuild, got {steps}"
    );
    assert!(!restored.needs_attr_rebuild());
    assert!(!restored.attr_index.is_type_restored_cold(orders_id));
    assert!(!restored.attr_index.is_type_restored_cold(jobs_id));
    assert!(restored.attr_index.is_type_restored_cold(plain_id));

    let served_ref = compare_at(&restored, &reference, &[2_000, 3_200, 9_000])?;
    let _ = compare_at(&restored, &live, &[2_000, 3_200, 9_000])?;
    assert!(served_ref.0 > 300, "only {} STATS served", served_ref.0);
    assert!(served_ref.1 > 40, "only {} COUNTs served", served_ref.1);

    // Post-rebuild live writes stay in lockstep too.
    for shard in [&mut live, &mut reference, &mut restored] {
        write_flows(shard, (42, 48))?;
        shard.cool();
        shard.settle_cold(SETTLE);
    }
    let _ = compare_at(&restored, &reference, &[2_000, 3_200, 9_000])?;
    let _ = compare_at(&restored, &live, &[2_000, 3_200, 9_000])?;

    // Swap in an empty ColdStore to prove post-rebuild indexed STATS, multi-attr
    // AND, and multi-value IN COUNT answer with ZERO cold disk reads.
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
fn step_attr_rebuild_respects_rebuild_batch_bound() -> TestResult {
    let total = REBUILD_BATCH.saturating_add(88);
    let expected = i64::try_from(total)?;
    let mut live = shard_with_store(RETENTION_MS, open_cold_store("wf-restart-batch-bound")?)?;
    live.list_stubs();
    live.go_live();
    set_indexed_policy(&mut live, "orders", &["region"])?;
    let p0 = Partition::parse(b"p0");
    for n in 0..total {
        let id = format!("ord-{n}");
        let at = 1_000_u64.saturating_add(u64::try_from(n).unwrap_or(0));
        create_flow(
            &mut live,
            &p0,
            (&id, "orders", at),
            &[("region", Term::text("eu"))],
        )?;
        claim_and_complete(&mut live, &p0, &id, at + 1, Some(at + 2))?;
    }
    live.cool();
    live.settle_cold(SETTLE);
    assert_eq!(cold_flows(&live), total);

    let store = Arc::clone(&live.cold.store);
    let mut restored = restore_from_snapshot(&mut live, store, 10_000)?;
    restored.pack_indexes();
    restored.go_live();
    let orders_id = restored.names.lookup(b"orders").ok_or("orders id")?;
    let fql = "FROM runs WHERE partition_key = 'p0' AND type = 'orders' \
               AND attribute.region = 'eu' RETURN COUNT";

    // Step 1 processes REBUILD_BATCH stubs; 88 remain, so orders stays fallback.
    assert!(restored.step_attr_rebuild());
    assert!(restored.needs_attr_rebuild());
    assert!(restored.attr_index.is_type_restored_cold(orders_id));
    assert_eq!(query_count(&restored, &p0, fql, 10_000)?, expected);

    // Step 2 finishes the remaining 88 stubs and clears orders.
    assert!(!restored.step_attr_rebuild());
    assert!(!restored.needs_attr_rebuild());
    assert!(!restored.attr_index.is_type_restored_cold(orders_id));

    restored.cold.reader = RefCell::new(open_cold_store("wf-restart-batch-empty")?.reader_handle());
    assert_eq!(query_count(&restored, &p0, fql, 10_000)?, expected);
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
    assert!(restored.needs_attr_rebuild());

    let mut steps = 0_usize;
    while restored.step_attr_rebuild() {
        steps = steps.saturating_add(1);
        assert!(steps < 16, "unreadable rebuild should terminate promptly");
    }
    assert!(!restored.needs_attr_rebuild());

    let orders_id = restored.names.lookup(b"orders").ok_or("orders id")?;
    let jobs_id = restored.names.lookup(b"jobs").ok_or("jobs id")?;
    assert!(restored.attr_index.is_type_restored_cold(orders_id));
    assert!(restored.attr_index.is_type_restored_cold(jobs_id));
    Ok(())
}
