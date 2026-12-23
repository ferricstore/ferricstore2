//! Review rule 4: a shard that compacts its slab and prunes its indexes
//! answers every claim, read and sweep as one that never does.
//!
//! Two live shards take the same creates (through the leader's `execute_into`),
//! claims (`claim_packed`), lease changes, completions, sweeps and cold
//! settlements from a seeded generator. Only the subject runs upkeep (floor
//! lowered, time moving past its cooldown) and the snapshot-path prune. Every
//! reply and every WAL byte must be equal, so a `SlotId` that a compaction left
//! on the wrong Flow, or on none, shows as a different claim.

mod observe;
mod ops;

use std::collections::HashMap;

use wf_application::commands::queue::Partition;

use super::super::ShardState;
use super::{RETENTION_MS_SHORT, SETTLE, TestResult, ensure, shard as new_shard};
use observe::{observe, reads};

const TYPES: [&str; 2] = ["jobs", "mail"];

/// `SplitMix64`: the run replays from its seed.
struct Rng(u64);

impl Rng {
    fn below(&mut self, bound: u32) -> u32 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^= mixed >> 31;
        u32::try_from(mixed % u64::from(bound.max(1))).unwrap_or(0)
    }

    fn index(&mut self, len: usize) -> usize {
        usize::try_from(self.below(u32::try_from(len).unwrap_or(1))).unwrap_or(0)
    }
}

/// A claimed Flow a later step may complete, extend, retry, fail or cancel.
#[derive(Clone)]
struct Run {
    partition: Partition,
    id: Vec<u8>,
    token: Vec<u8>,
    fence: u64,
}

/// How much of each kind the run did, so it cannot pass by doing nothing.
#[derive(Default, Debug)]
struct Done {
    created: usize,
    claimed: usize,
    reclaimed: usize,
    completed: u32,
    extended: u32,
    retried: u32,
    expired: usize,
    /// Claims that preferred partitions (ADR-050).
    preferred: usize,
}

struct Pair {
    subject: ShardState,
    reference: ShardState,
    rng: Rng,
    now: u64,
    next_id: u32,
    parts: HashMap<Vec<u8>, Partition>,
    running: Vec<Run>,
    done: Done,
}

/// The same value from both shards, or the way they differ.
fn same<T: PartialEq + std::fmt::Debug>(what: &str, subject: T, reference: T) -> TestResult<T> {
    if subject != reference {
        return Err(format!("{what}: subject {subject:?} != reference {reference:?}").into());
    }
    drop(reference);
    Ok(subject)
}

impl Pair {
    fn new(seed: u64) -> TestResult<Self> {
        let mut subject = new_shard(RETENTION_MS_SHORT)?;
        subject.upkeep.floor = 32;
        Ok(Self {
            subject,
            reference: new_shard(RETENTION_MS_SHORT)?,
            rng: Rng(seed),
            now: 100_000,
            next_id: 0,
            parts: HashMap::new(),
            running: Vec::new(),
            done: Done::default(),
        })
    }

    /// Everything either shard answers, by key and by catalog count.
    fn compare(&self) -> TestResult {
        same("rows", observe(&self.subject), observe(&self.reference))?;
        for shard in [&self.subject, &self.reference] {
            shard.check_slot_indexes()?;
            shard.check_type_bucket_invariants()?;
            shard.check_preferred_index()?;
        }
        let counters = |shard: &ShardState| {
            (
                shard.ready(),
                shard.ready_by_priority(),
                shard.leased(),
                shard.earliest_lease(),
            )
        };
        same(
            "counters",
            counters(&self.subject),
            counters(&self.reference),
        )?;
        for read in reads() {
            let subject = self.subject.tally(&read, self.now);
            same("tally", subject, self.reference.tally(&read, self.now))?;
        }
        Ok(())
    }

    fn round(&mut self, (spread, drain): (bool, bool)) -> TestResult {
        self.now += 6_000 + u64::from(self.rng.below(10_000));
        let count = if spread {
            450
        } else {
            80 + self.rng.below(240)
        };
        self.create_burst(count, spread)?;
        for _ in 0..3 {
            let request = self.random_request();
            self.claim(&request)?;
            self.work(usize::try_from(count)? / 3)?;
        }
        if drain {
            self.drain()?;
        }
        self.now += 3_000;
        self.sweep()?;
        for shard in [&mut self.subject, &mut self.reference] {
            shard.cool();
            shard.settle_cold(SETTLE);
        }
        self.compare()?;
        // The subject gives memory back, as an idle shard would; sometimes by
        // the snapshot path instead.
        if self.rng.below(5) == 0 {
            self.subject.prune_empty_indexes();
        } else {
            self.subject.upkeep(self.now);
        }
        self.compare()
    }
}

fn run(seed: u64) -> TestResult {
    let mut pair = Pair::new(seed)?;
    let kinds = [
        (false, false),
        (false, true),
        (true, true),
        (false, false),
        (false, false),
    ];
    for round in 0..15 {
        pair.round(kinds[round % kinds.len()])?;
    }
    let (compactions, prunes) = (pair.subject.upkeep.compactions, pair.subject.upkeep.prunes);
    let done = &pair.done;
    let report = format!("{done:?} compactions {compactions} prunes {prunes}");
    let counts = (
        pair.reference.upkeep.compactions,
        pair.reference.upkeep.prunes,
    );
    ensure(
        compactions >= 3,
        &format!("too few compactions to prove anything: {report}"),
    )?;
    ensure(prunes >= 1, &format!("no index prune ran: {report}"))?;
    ensure(counts == (0, 0), "the reference shard ran upkeep")?;
    ensure(done.created > 1_000 && done.claimed > 500, &report)?;
    ensure(
        done.completed > 100 && done.extended > 5 && done.retried > 5,
        &report,
    )?;
    ensure(done.reclaimed > 5 && done.expired > 300, &report)?;
    ensure(done.preferred > 10, &report)?;
    Ok(())
}

#[test]
fn compacted_and_uncompacted_shards_agree_under_random_ops() -> TestResult {
    for seed in [1, 2, 3, 0xC0_FFEE, 0xDEAD_BEEF] {
        run(seed).map_err(|error| format!("seed {seed}: {error}"))?;
    }
    Ok(())
}
