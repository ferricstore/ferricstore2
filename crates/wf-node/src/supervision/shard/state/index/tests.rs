//! Invariant tests for per-`flow_type` 64-bucket presence tracking in
//! [`ShardState`]: direct/logged lifecycle transitions, bucket collisions,
//! exotic priority clamping, and snapshot/export restoration.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use wf_application::commands::queue::Partition;
use wf_domain::workflow::Outcome;
use wf_storage::cold::{ColdQueue, ColdStore};

use super::super::super::command::Logged;
use super::super::super::{Part, ShardSummary, image};
use super::super::{Exported, ShardState};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

static NEXT: AtomicU64 = AtomicU64::new(0);

fn fresh_shard() -> TestResult<ShardState> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let directory = std::env::temp_dir().join(format!(
        "wf-index-buckets-{}-{nanos}-{}",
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

fn create_flow(
    shard: &mut ShardState,
    partition: &Partition,
    id: &[u8],
    flow_type: &[u8],
    priority: u8,
    now: u64,
) -> TestResult {
    let outcome = shard
        .apply(&Logged::Create {
            now,
            partition: partition.clone(),
            id: id.to_vec(),
            flow_type: flow_type.to_vec(),
            state: b"queued".to_vec(),
            run_at: None,
            payload: None,
            priority,
        })
        .map_err(|error| format!("create: {error:?}"))?;
    if outcome != Outcome::Changed {
        return Err(format!("expected Changed, got {outcome:?}").into());
    }
    shard.check_type_bucket_invariants()?;
    Ok(())
}

fn claim_flow(
    shard: &mut ShardState,
    partition: &Partition,
    id: &[u8],
    token: &[u8],
    now: u64,
    reclaim: bool,
) -> TestResult {
    let expected = if reclaim {
        b"running".as_slice()
    } else {
        b"queued".as_slice()
    };
    let outcome = shard
        .apply(&Logged::Claim {
            now,
            partition: partition.clone(),
            id: id.to_vec(),
            expected_state: expected.to_vec(),
            worker: b"worker".to_vec(),
            token: token.to_vec(),
            lease_ms: 100,
            reclaim,
        })
        .map_err(|error| format!("claim: {error:?}"))?;
    if outcome != Outcome::Changed {
        return Err(format!("expected Changed, got {outcome:?}").into());
    }
    shard.check_type_bucket_invariants()?;
    Ok(())
}

fn complete_flow(
    shard: &mut ShardState,
    partition: &Partition,
    id: &[u8],
    token: &[u8],
    fence: u64,
    now: u64,
) -> TestResult {
    let outcome = shard
        .apply(&Logged::Complete {
            now,
            partition: partition.clone(),
            id: id.to_vec(),
            token: token.to_vec(),
            fence,
            result: None,
        })
        .map_err(|error| format!("complete: {error:?}"))?;
    if outcome != Outcome::Changed {
        return Err(format!("expected Changed, got {outcome:?}").into());
    }
    shard.check_type_bucket_invariants()?;
    Ok(())
}

/// Finds two distinct `flow_type` names that hash to the same 64-bucket.
fn colliding_pair() -> TestResult<(Vec<u8>, Vec<u8>)> {
    let mut seen: HashMap<usize, Vec<u8>> = HashMap::new();
    for index in 0_u32..256 {
        let candidate = format!("collide-type-{index}").into_bytes();
        let bucket = ShardSummary::type_bucket(&candidate);
        if let Some(first) = seen.insert(bucket, candidate.clone()) {
            return Ok((first, candidate));
        }
    }
    Err("pigeonhole collision not found in 256 candidates".into())
}

#[test]
fn direct_lifecycle_and_high_priority_clamp_keep_masks_exact() -> TestResult {
    let mut shard = fresh_shard()?;
    let part = Partition::Auto(0);
    let bit_a = ShardSummary::type_bit(b"jobs_a");
    let bit_b = ShardSummary::type_bit(b"jobs_b");
    assert_eq!(shard.type_bucket_masks(), ([0, 0, 0], 0));

    create_flow(&mut shard, &part, b"a0", b"jobs_a", 0, 10)?;
    create_flow(&mut shard, &part, b"a1", b"jobs_a", 1, 11)?;
    create_flow(&mut shard, &part, b"a5", b"jobs_a", 5, 12)?;
    create_flow(&mut shard, &part, b"b2", b"jobs_b", 2, 13)?;
    let (ready, leased) = shard.type_bucket_masks();
    assert_eq!(ready, [bit_a, bit_a, bit_a | bit_b]);
    assert_eq!(leased, 0);

    // Claiming moves a0 from ready_p0 to leased_buckets; reclaim preserves leased_buckets.
    claim_flow(&mut shard, &part, b"a0", b"tok-1", 20, false)?;
    assert_eq!(
        shard.type_bucket_masks(),
        ([0, bit_a, bit_a | bit_b], bit_a)
    );
    claim_flow(&mut shard, &part, b"a0", b"tok-2", 200, true)?;
    assert_eq!(
        shard.type_bucket_masks(),
        ([0, bit_a, bit_a | bit_b], bit_a)
    );

    // Completing clears leased_buckets; claiming and completing a5 clears bit_a from ready_p2
    // while leaving bit_b intact.
    complete_flow(&mut shard, &part, b"a0", b"tok-2", 2, 210)?;
    assert_eq!(shard.type_bucket_masks(), ([0, bit_a, bit_a | bit_b], 0));
    claim_flow(&mut shard, &part, b"a5", b"tok-3", 220, false)?;
    assert_eq!(shard.type_bucket_masks(), ([0, bit_a, bit_b], bit_a));
    complete_flow(&mut shard, &part, b"a5", b"tok-3", 1, 230)?;
    assert_eq!(shard.type_bucket_masks(), ([0, bit_a, bit_b], 0));

    // Drain remaining Flows and confirm every mask returns to 0.
    claim_flow(&mut shard, &part, b"a1", b"tok-4", 240, false)?;
    complete_flow(&mut shard, &part, b"a1", b"tok-4", 1, 250)?;
    claim_flow(&mut shard, &part, b"b2", b"tok-5", 260, false)?;
    complete_flow(&mut shard, &part, b"b2", b"tok-5", 1, 270)?;
    assert_eq!(shard.type_bucket_masks(), ([0, 0, 0], 0));
    Ok(())
}

#[test]
fn bucket_collision_refcounts_independently() -> TestResult {
    let (first, second) = colliding_pair()?;
    let bit = ShardSummary::type_bit(&first);
    assert_eq!(bit, ShardSummary::type_bit(&second));

    let mut shard = fresh_shard()?;
    let part = Partition::Auto(1);
    create_flow(&mut shard, &part, b"f1", &first, 1, 10)?;
    create_flow(&mut shard, &part, b"f2", &second, 1, 11)?;
    assert_eq!(shard.type_bucket_masks(), ([0, bit, 0], 0));

    // Claiming f1 leaves f2 in the shared ready_p1 bucket and sets leased_buckets.
    claim_flow(&mut shard, &part, b"f1", b"t1", 20, false)?;
    assert_eq!(shard.type_bucket_masks(), ([0, bit, 0], bit));

    // Completing f1 clears leased_buckets while keeping ready_p1 set for f2.
    complete_flow(&mut shard, &part, b"f1", b"t1", 1, 30)?;
    assert_eq!(shard.type_bucket_masks(), ([0, bit, 0], 0));

    // Claiming f2 finally clears ready_p1; completing f2 clears leased_buckets.
    claim_flow(&mut shard, &part, b"f2", b"t2", 40, false)?;
    assert_eq!(shard.type_bucket_masks(), ([0, 0, 0], bit));
    complete_flow(&mut shard, &part, b"f2", b"t2", 1, 50)?;
    assert_eq!(shard.type_bucket_masks(), ([0, 0, 0], 0));
    Ok(())
}

#[test]
fn snapshot_and_portable_install_preserve_exact_type_bucket_masks() -> TestResult {
    let mut live = fresh_shard()?;
    let part = Partition::Auto(2);
    create_flow(&mut live, &part, b"r0", b"alpha", 0, 10)?;
    create_flow(&mut live, &part, b"r1", b"beta", 1, 11)?;
    create_flow(&mut live, &part, b"r2", b"gamma", 2, 12)?;
    create_flow(&mut live, &part, b"l0", b"delta", 0, 13)?;
    claim_flow(&mut live, &part, b"l0", b"tok", 20, false)?;
    create_flow(&mut live, &part, b"done", b"epsilon", 2, 21)?;
    claim_flow(&mut live, &part, b"done", b"tok2", 22, false)?;
    complete_flow(&mut live, &part, b"done", b"tok2", 1, 23)?;
    let expected = live.type_bucket_masks();

    // 1. Local snapshot capture + restore.
    let captured = live
        .image(30, (1, None))
        .ok_or("snapshot capture returned None")?;
    let decoded = image::decode(&captured.image).ok_or("snapshot decode failed")?;
    let mut restored = fresh_shard()?;
    for record in decoded.records {
        restored.restore(record);
    }
    restored.pack_indexes();
    restored.check_type_bucket_invariants()?;
    assert_eq!(restored.type_bucket_masks(), expected);

    // 2. Portable export_to + install_from.
    let mut parts: Vec<Part> = Vec::new();
    live.export_to(30, &mut |exported| match exported {
        Exported::Block(bytes) => {
            parts.push(Part::Block(bytes));
            true
        }
        Exported::Framed(bytes) => {
            let mut rest = bytes.as_slice();
            while let Some((head, tail)) = rest.split_at_checked(4) {
                let len = u32::from_be_bytes([
                    *head.first().unwrap_or(&0),
                    *head.get(1).unwrap_or(&0),
                    *head.get(2).unwrap_or(&0),
                    *head.get(3).unwrap_or(&0),
                ]);
                let Some((body, after)) = usize::try_from(len)
                    .ok()
                    .and_then(|n| tail.split_at_checked(n))
                else {
                    return false;
                };
                parts.push(Part::Block(body.to_vec()));
                rest = after;
            }
            true
        }
        Exported::Part(_, reply) => reply.send(None).is_ok(),
        Exported::Reuse(_, reply) => reply.send(true).is_ok(),
    })
    .ok_or("export_to returned None")?;
    parts.push(Part::Commit);

    let mut installed = fresh_shard()?;
    let mut iter = parts.into_iter();
    installed
        .install_from(&mut || iter.next())
        .ok_or("install_from returned None")?;
    installed.check_type_bucket_invariants()?;
    assert_eq!(installed.type_bucket_masks(), expected);
    Ok(())
}
