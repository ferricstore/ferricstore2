//! Parked claims by the partitions and states they prefer (ADR-050, ADR-066).
//!
//! The scope queues decide who may be woken; this index says who is woken
//! first for an arrival: the claim that ranks its partition best, then the one
//! that ranks its state best, then the one that parked first. An arrival of an
//! auto partition does not say which bucket it is of, so only named partitions
//! are kept.

use std::collections::BTreeMap;

use foldhash::HashMap;
use wf_application::commands::queue::{Partition, Preference};

/// The rank of a partition or a state the waiter does not prefer.
const REST: u8 = u8::MAX;

/// How a waiter ranks an arrival: its partition, then its state.
pub(super) type Rank = (u8, u8);

/// A rank, and the waiter's place among all that parked.
type Place = (Rank, u64);

/// Waiters in the order they are woken in.
type Line = BTreeMap<Place, usize>;

/// Lines by the name of a partition or a state.
type Lines = HashMap<Vec<u8>, Line>;

/// The waiters of one `flow_type` by what they prefer.
///
/// One that prefers a partition and a state is in the lines of each and in that
/// of the pair, so an arrival finds the best without a look at all who prefer
/// its partition.
#[derive(Default)]
pub(super) struct Preferring {
    partitions: Lines,
    states: Lines,
    pairs: HashMap<Vec<u8>, Lines>,
}

/// Each of `listed` with its rank, repeats left out.
fn ranked<T: PartialEq>(listed: &[T], most: usize) -> impl Iterator<Item = (&T, u8)> {
    let named = listed.iter().take(most).enumerate();
    named.filter_map(|(at, name)| {
        let rank = u8::try_from(at).ok()?;
        let first = !listed.iter().take(at).any(|before| before == name);
        first.then_some((name, rank))
    })
}

fn partitions(prefer: &Preference) -> impl Iterator<Item = (&[u8], u8)> {
    let listed = ranked(&prefer.partitions, Preference::MAX_PARTITIONS);
    listed.filter_map(|(partition, rank)| match partition {
        Partition::Named(name) => Some((name.as_slice(), rank)),
        Partition::Auto(_) => None,
    })
}

fn states(prefer: &Preference) -> impl Iterator<Item = (&[u8], u8)> {
    let listed = ranked(&prefer.states, Preference::MAX_STATES);
    listed.map(|(state, rank)| (state.as_slice(), rank))
}

/// How a waiter that prefers `prefer` ranks an arrival in `state` of the
/// partition `name`, `None` for an auto one.
pub(super) fn rank(prefer: &Preference, name: Option<&[u8]>, state: &[u8]) -> Rank {
    let partition =
        partitions(prefer).find_map(|(named, rank)| (Some(named) == name).then_some(rank));
    let state = prefer.state_rank(state);
    (partition.unwrap_or(REST), state.unwrap_or(REST))
}

fn enter(lines: &mut Lines, name: &[u8], place: Place, id: usize) {
    if let Some(line) = lines.get_mut(name) {
        line.insert(place, id);
    } else {
        lines.insert(name.to_vec(), BTreeMap::from([(place, id)]));
    }
}

fn leave(lines: &mut Lines, name: &[u8], place: Place) {
    let Some(line) = lines.get_mut(name) else {
        return;
    };
    line.remove(&place);
    if line.is_empty() {
        lines.remove(name);
    }
}

impl Preferring {
    /// Adds waiter `id`, the `seq`th that parked.
    pub(super) fn link(&mut self, prefer: Option<&Preference>, seq: u64, id: usize) {
        let Some(prefer) = prefer else {
            return;
        };
        for (state, rank) in states(prefer) {
            enter(&mut self.states, state, ((REST, rank), seq), id);
        }
        for (name, rank) in partitions(prefer) {
            enter(&mut self.partitions, name, ((rank, REST), seq), id);
            if prefer.states.is_empty() {
                continue;
            }
            let mut lines = self.pairs.remove(name).unwrap_or_default();
            for (state, second) in states(prefer) {
                enter(&mut lines, state, ((rank, second), seq), id);
            }
            self.pairs.insert(name.to_vec(), lines);
        }
    }

    /// Takes the `seq`th waiter that parked out.
    pub(super) fn unlink(&mut self, prefer: Option<&Preference>, seq: u64) {
        let Some(prefer) = prefer else {
            return;
        };
        for (state, rank) in states(prefer) {
            leave(&mut self.states, state, ((REST, rank), seq));
        }
        for (name, rank) in partitions(prefer) {
            leave(&mut self.partitions, name, ((rank, REST), seq));
            let Some(lines) = self.pairs.get_mut(name) else {
                continue;
            };
            for (state, second) in states(prefer) {
                leave(lines, state, ((rank, second), seq));
            }
            if lines.is_empty() {
                self.pairs.remove(name);
            }
        }
    }

    /// The waiters that prefer partition `name`, `None` for an auto one, or
    /// `state`, in the order they are woken in. One that prefers both comes
    /// again, by a worse rank than its own ([`rank`]).
    pub(super) fn iter(
        &self,
        name: Option<&[u8]>,
        state: &[u8],
    ) -> impl Iterator<Item = (Rank, usize)> {
        let pairs = name.and_then(|name| self.pairs.get(name)?.get(state));
        let mut pairs = pairs.into_iter().flatten().peekable();
        let alone = name.and_then(|name| self.partitions.get(name));
        let mut alone = alone.into_iter().flatten().peekable();
        let of_partition = std::iter::from_fn(move || match (pairs.peek(), alone.peek()) {
            (Some((pair, _)), Some((other, _))) if other < pair => alone.next(),
            (Some(_), _) => pairs.next(),
            (None, _) => alone.next(),
        });
        of_partition
            .chain(self.states.get(state).into_iter().flatten())
            .map(|(&(rank, _), &id)| (rank, id))
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.partitions.is_empty() && self.states.is_empty() && self.pairs.is_empty()
    }
}
