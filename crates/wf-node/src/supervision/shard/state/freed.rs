//! Zero-allocation per-round arrival staging for direct lifecycle transitions,
//! retries, and signals (ADR-013, Wave 10B).
//!
//! Direct transitions/retries record a 16-byte `Copy` [`FreedEntry`] and flip
//! the `flow_type`'s precomputed epoch-bucket bit without allocating or scanning
//! `Vec<Arrival>`. At round end, [`ShardState::drain_freed_entries`] runs ONLY
//! inside `Waiters::arrived_buckets` when at least one touched bucket actually
//! has a parked waiter, coalescing entries in O(n) via interned `(type_id,
//! state_id, part_key, priority)` keys before resolving byte names once per
//! unique arrival.

use wf_application::commands::queue::Partition;

use super::super::super::waiters::{Arrival, ArrivalCoalescer, ArrivalPartition, BucketMask};
use super::cold::names::{Names, Partitions, STATE_RUNNING, builtin_state_bytes};
use super::{Map, ShardState};

/// Sentinel partition key grouping every `Partition::Auto(_)` entry together
/// as [`ArrivalPartition::Auto`].
const AUTO_PART_KEY: u32 = u32::MAX;

/// Threshold above which integer-keyed coalescing uses a hash map instead of a
/// tiny linear scan.
const ENTRY_HASH_THRESHOLD: usize = 8;

/// Maximum retained entry-buffer capacity across rounds.
const MAX_RETAINED_CAPACITY: usize = 4_096;

/// One Flow made claimable on the direct path during the current round, or one
/// that runs and whose lease ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct FreedEntry {
    pub(super) type_id: u32,
    pub(super) state_id: u32,
    pub(super) part_id: u32,
    pub(super) priority: u8,
    pub(super) bucket: u8,
}

/// Round-scoped arrivals from FIFO lanes (`arrivals`) and direct transitions /
/// retries / signals (`entries` + `buckets`).
#[derive(Default)]
pub(super) struct FreedLog {
    arrivals: Vec<Arrival>,
    entries: Vec<FreedEntry>,
    buckets: BucketMask,
}

impl FreedLog {
    /// Records one FIFO-lane arrival immediately (used only for FIFO policies).
    pub(super) fn push_arrival(&mut self, arrival: Arrival) {
        Arrival::merge(&mut self.arrivals, arrival);
    }

    /// Stages one zero-allocation direct arrival for the current round.
    #[inline]
    pub(super) fn push_entry(&mut self, entry: FreedEntry) {
        self.buckets.insert(usize::from(entry.bucket));
        self.entries.push(entry);
    }

    /// Takes any FIFO-lane arrivals recorded this round.
    pub(super) fn take_arrivals(&mut self) -> Vec<Arrival> {
        std::mem::take(&mut self.arrivals)
    }

    /// Takes the epoch-bucket mask touched by staged direct arrivals.
    pub(super) fn take_buckets(&mut self) -> BucketMask {
        std::mem::take(&mut self.buckets)
    }

    /// Clears staged direct entries after the round's wakeup check completes.
    pub(super) fn clear_entries(&mut self) {
        self.entries.clear();
        if self.entries.capacity() > MAX_RETAINED_CAPACITY {
            self.entries.shrink_to(256);
        }
    }

    /// Partition ids referenced by staged direct entries (protected from
    /// mid-round pruning).
    pub(super) fn active_part_ids(&self) -> impl Iterator<Item = u32> + '_ {
        self.entries.iter().map(|entry| entry.part_id)
    }

    /// Coalesces staged entries whose bucket is in `parked` in O(n) and pushes
    /// each unique arrival into `out`.
    pub(super) fn drain_entries_into(
        &mut self,
        parked: BucketMask,
        names: &Names,
        partitions: &Partitions,
        out: &mut ArrivalCoalescer,
    ) {
        if self.entries.is_empty() {
            return;
        }
        let matching = self
            .entries
            .iter()
            .filter(|entry| parked.contains(usize::from(entry.bucket)))
            .count();
        if matching == 0 {
            self.clear_entries();
            return;
        }
        if matching <= ENTRY_HASH_THRESHOLD {
            let small = coalesce_small(self.entries.drain(..), matching, parked, partitions);
            emit_coalesced(small, names, partitions, out);
        } else {
            let counts = coalesce_indexed(self.entries.drain(..), matching, parked, partitions);
            emit_coalesced(counts, names, partitions, out);
        }
        if self.entries.capacity() > MAX_RETAINED_CAPACITY {
            self.entries.shrink_to(256);
        }
    }
}

fn entry_key(
    entry: FreedEntry,
    parked: BucketMask,
    partitions: &Partitions,
) -> Option<(u32, u32, u32, u8)> {
    if !parked.contains(usize::from(entry.bucket)) {
        return None;
    }
    let part_key = classify_part(partitions, entry.part_id)?;
    Some((entry.type_id, entry.state_id, part_key, entry.priority))
}

fn coalesce_small(
    entries: impl Iterator<Item = FreedEntry>,
    cap: usize,
    parked: BucketMask,
    partitions: &Partitions,
) -> Vec<((u32, u32, u32, u8), usize)> {
    let mut small: Vec<((u32, u32, u32, u8), usize)> = Vec::with_capacity(cap);
    for key in entries.filter_map(|entry| entry_key(entry, parked, partitions)) {
        if let Some((_, count)) = small.iter_mut().find(|(k, _)| *k == key) {
            *count = count.saturating_add(1);
        } else {
            small.push((key, 1));
        }
    }
    small
}

fn coalesce_indexed(
    entries: impl Iterator<Item = FreedEntry>,
    cap: usize,
    parked: BucketMask,
    partitions: &Partitions,
) -> Map<(u32, u32, u32, u8), usize> {
    let mut counts: Map<(u32, u32, u32, u8), usize> = Map::default();
    counts.reserve(cap.min(512));
    for key in entries.filter_map(|entry| entry_key(entry, parked, partitions)) {
        let count = counts.entry(key).or_insert(0);
        *count = count.saturating_add(1);
    }
    counts
}

fn classify_part(partitions: &Partitions, part_id: u32) -> Option<u32> {
    match partitions.get(part_id)? {
        Partition::Auto(_) => Some(AUTO_PART_KEY),
        Partition::Named(_) => Some(part_id),
    }
}

fn emit_coalesced(
    entries: impl IntoIterator<Item = ((u32, u32, u32, u8), usize)>,
    names: &Names,
    partitions: &Partitions,
    out: &mut ArrivalCoalescer,
) {
    for ((type_id, state_id, part_key, priority), count) in entries {
        let Some(flow_type) = names.name(type_id) else {
            continue;
        };
        let state = match builtin_state_bytes(state_id) {
            Some(builtin) => builtin.to_vec(),
            None => match names.name(state_id) {
                Some(name) => name.to_vec(),
                None => continue,
            },
        };
        let partition = if part_key == AUTO_PART_KEY {
            ArrivalPartition::Auto
        } else {
            match partitions.get(part_key) {
                Some(Partition::Named(name)) => ArrivalPartition::Named(name.clone()),
                _ => continue,
            }
        };
        out.push(Arrival {
            flow_type: flow_type.to_vec(),
            state,
            priority,
            partition,
            count,
            // A Flow comes to run only when it is claimed, which frees nothing.
            lost: state_id == STATE_RUNNING,
        });
    }
}

impl ShardState {
    /// Records a zero-allocation direct arrival when live.
    #[inline]
    pub(super) fn note_arrival(&mut self, type_id: u32, state_id: u32, part_id: u32, priority: u8) {
        if !self.live {
            return;
        }
        let bucket = self.names.epoch_bucket(type_id);
        self.freed.push_entry(FreedEntry {
            type_id,
            state_id,
            part_id,
            priority,
            bucket,
        });
    }

    /// Epoch buckets touched by direct transitions/retries/signals this round.
    pub(crate) fn take_freed_buckets(&mut self) -> BucketMask {
        self.freed.take_buckets()
    }

    /// Materializes staged direct arrivals for `parked` buckets into `out`.
    pub(crate) fn drain_freed_entries(&mut self, parked: BucketMask, out: &mut ArrivalCoalescer) {
        self.freed
            .drain_entries_into(parked, &self.names, &self.partitions, out);
    }

    /// Discards staged direct arrivals once the round's wakeup check finished.
    pub(crate) fn clear_freed_entries(&mut self) {
        self.freed.clear_entries();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::supervision::waiters::Waiters;

    #[test]
    fn staged_entries_stay_zero_alloc_when_unparked_and_coalesce_linearly_when_parked() {
        let mut names = Names::default();
        let mut partitions = Partitions::default();
        let mut log = FreedLog::default();

        let t_a = names.id(b"orders").unwrap_or(u32::MAX);
        let t_b = names.id(b"billing").unwrap_or(u32::MAX);
        let s2 = names.id(b"step2").unwrap_or(u32::MAX);
        let b_a = names.epoch_bucket(t_a);
        let b_b = names.epoch_bucket(t_b);
        assert_eq!(usize::from(b_a), Waiters::bucket_for(b"orders"));
        assert_eq!(usize::from(b_b), Waiters::bucket_for(b"billing"));

        // Stage 512 distinct named partitions (x2 each) + 10 auto buckets for `orders`
        // and 16 entries for `billing`.
        for i in 0..512_usize {
            let part = Partition::Named(format!("part-{i}").into_bytes());
            let pid = partitions.id(&part);
            for _ in 0..2 {
                log.push_entry(FreedEntry {
                    type_id: t_a,
                    state_id: s2,
                    part_id: pid,
                    priority: 0,
                    bucket: b_a,
                });
            }
        }
        for bucket in 0..10_u8 {
            let pid = partitions.id(&Partition::Auto(bucket));
            log.push_entry(FreedEntry {
                type_id: t_a,
                state_id: s2,
                part_id: pid,
                priority: 0,
                bucket: b_a,
            });
        }
        let bill_part = partitions.id(&Partition::Named(b"bill-0".to_vec()));
        for _ in 0..16 {
            log.push_entry(FreedEntry {
                type_id: t_b,
                state_id: s2,
                part_id: bill_part,
                priority: 1,
                bucket: b_b,
            });
        }

        let touched = log.take_buckets();
        assert!(touched.contains(usize::from(b_a)));
        assert!(touched.contains(usize::from(b_b)));

        // Drain with ONLY `orders` parked: `billing` is skipped unless buckets collide.
        let mut parked = BucketMask::default();
        parked.insert(usize::from(b_a));
        let mut out = ArrivalCoalescer::default();
        log.drain_entries_into(parked, &names, &partitions, &mut out);
        let arrivals = out.into_vec();

        let order_named: Vec<&Arrival> = arrivals
            .iter()
            .filter(|a| {
                a.flow_type == b"orders" && matches!(a.partition, ArrivalPartition::Named(_))
            })
            .collect();
        let order_auto: Vec<&Arrival> = arrivals
            .iter()
            .filter(|a| a.flow_type == b"orders" && a.partition == ArrivalPartition::Auto)
            .collect();
        assert_eq!(order_named.len(), 512);
        assert!(order_named.iter().all(|a| a.count == 2));
        assert_eq!(order_auto.len(), 1);
        assert_eq!(order_auto[0].count, 10);
        if b_a != b_b {
            assert!(arrivals.iter().all(|a| a.flow_type != b"billing"));
        }
    }
}
