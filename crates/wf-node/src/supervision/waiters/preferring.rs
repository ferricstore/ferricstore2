//! Parked claims by the partitions they prefer (ADR-050).
//!
//! The scope queues decide who may be woken; this index says who is woken
//! first for an arrival in a partition: the claim that ranks it best, then the
//! one that parked first. An arrival of an auto partition does not say which
//! bucket it is of, so only named partitions are kept.

use std::collections::BTreeMap;

use foldhash::HashMap;
use wf_application::commands::queue::{Partition, Preference};

/// A partition's rank for the waiter, and the waiter's place among all.
type Place = (u8, u64);

/// The waiters of one `flow_type` by the named partitions they prefer.
#[derive(Default)]
pub(super) struct Preferring {
    by_name: HashMap<Vec<u8>, BTreeMap<Place, usize>>,
}

/// The distinct named partitions of `prefer` with their best (lowest) rank.
fn named(prefer: Option<&Preference>) -> impl Iterator<Item = (&[u8], u8)> {
    let partitions = prefer.map_or(&[][..], |prefer| prefer.partitions.as_slice());
    let mut seen: [&[u8]; Preference::MAX_PARTITIONS] = [&[]; Preference::MAX_PARTITIONS];
    let mut count = 0_usize;
    partitions
        .iter()
        .take(Preference::MAX_PARTITIONS)
        .zip(0_u8..)
        .filter_map(move |(partition, rank)| {
            let Partition::Named(name) = partition else {
                return None;
            };
            let slice = name.as_slice();
            if seen.get(..count).is_some_and(|prev| prev.contains(&slice)) {
                return None;
            }
            if let Some(slot) = seen.get_mut(count) {
                *slot = slice;
                count = count.saturating_add(1);
            }
            Some((slice, rank))
        })
}

impl Preferring {
    /// Adds waiter `id`, the `seq`th that parked.
    pub(super) fn link(&mut self, prefer: Option<&Preference>, seq: u64, id: usize) {
        for (name, rank) in named(prefer) {
            if let Some(waiters) = self.by_name.get_mut(name) {
                waiters.insert((rank, seq), id);
            } else {
                let first = BTreeMap::from([((rank, seq), id)]);
                self.by_name.insert(name.to_vec(), first);
            }
        }
    }

    /// Takes the `seq`th waiter that parked out.
    pub(super) fn unlink(&mut self, prefer: Option<&Preference>, seq: u64) {
        for (name, rank) in named(prefer) {
            let Some(waiters) = self.by_name.get_mut(name) else {
                continue;
            };
            waiters.remove(&(rank, seq));
            if waiters.is_empty() {
                self.by_name.remove(name);
            }
        }
    }

    /// Iterates the waiters that prefer partition `name` in wake order
    /// (best rank first, then longest parked) in a single pass.
    pub(super) fn iter(&self, name: &[u8]) -> impl Iterator<Item = usize> {
        self.by_name
            .get(name)
            .into_iter()
            .flat_map(|waiters| waiters.values().copied())
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.by_name.is_empty()
    }
}
