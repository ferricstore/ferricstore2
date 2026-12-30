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

use super::model::PartitionScope;
use super::queues::QueueSlot;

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
    states: Scoped,
    pairs: HashMap<Vec<u8>, Lines>,
}

/// Lines of states by what their waiters take from, as the scope queues
/// ([`QueueSlot`]): an arrival passes by those of other partitions.
#[derive(Default)]
struct Scoped {
    broad: Lines,
    auto: Lines,
    named: HashMap<Vec<u8>, Lines>,
}

impl Scoped {
    /// Changes the lines of the waiters that take from `scope`.
    fn change(&mut self, scope: &PartitionScope, change: impl FnOnce(&mut Lines)) {
        match (QueueSlot::classify(scope), QueueSlot::named_key(scope)) {
            (QueueSlot::Named, Some(name)) => change_under(&mut self.named, name, change),
            (QueueSlot::Auto, _) => change(&mut self.auto),
            (QueueSlot::Broad | QueueSlot::Named, _) => change(&mut self.broad),
        }
    }

    /// Those that prefer `state` and may take from partition `name`, `None` for
    /// an auto one.
    fn iter(&self, name: Option<&[u8]>, state: &[u8]) -> impl Iterator<Item = (Place, usize)> + '_ {
        let narrow = match name {
            Some(name) => self.named.get(name),
            None => Some(&self.auto),
        };
        let narrow = narrow.and_then(|lines| lines.get(state));
        merged(self.broad.get(state), narrow)
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.broad.is_empty() && self.auto.is_empty() && self.named.is_empty()
    }
}

/// Changes the lines under `name`, which is kept only while it has some.
fn change_under(named: &mut HashMap<Vec<u8>, Lines>, name: &[u8], change: impl FnOnce(&mut Lines)) {
    if let Some(lines) = named.get_mut(name) {
        change(lines);
        if lines.is_empty() {
            named.remove(name);
        }
        return;
    }
    let mut lines = Lines::default();
    change(&mut lines);
    if !lines.is_empty() {
        named.insert(name.to_vec(), lines);
    }
}

/// Both lines as one.
fn merged<'a>(
    one: Option<&'a Line>,
    other: Option<&'a Line>,
) -> impl Iterator<Item = (Place, usize)> + 'a {
    let mut one = one.into_iter().flatten().peekable();
    let mut other = other.into_iter().flatten().peekable();
    let next = std::iter::from_fn(move || match (one.peek(), other.peek()) {
        (Some((first, _)), Some((second, _))) if second < first => other.next(),
        (Some(_), _) => one.next(),
        (None, _) => other.next(),
    });
    next.map(|(place, id)| (*place, *id))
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

/// Enters `id` in the line of each state `prefer` names, by `partition` first.
fn enter_states(lines: &mut Lines, prefer: &Preference, (partition, seq): (u8, u64), id: usize) {
    for (state, rank) in states(prefer) {
        enter(lines, state, ((partition, rank), seq), id);
    }
}

/// Undoes [`enter_states`].
fn leave_states(lines: &mut Lines, prefer: &Preference, (partition, seq): (u8, u64)) {
    for (state, rank) in states(prefer) {
        leave(lines, state, ((partition, rank), seq));
    }
}

impl Preferring {
    /// Adds waiter `id`, the `seq`th that parked, which takes from `scope`.
    pub(super) fn link(
        &mut self,
        (prefer, scope): (Option<&Preference>, &PartitionScope),
        seq: u64,
        id: usize,
    ) {
        let Some(prefer) = prefer else {
            return;
        };
        self.states
            .change(scope, |lines| enter_states(lines, prefer, (REST, seq), id));
        for (name, rank) in partitions(prefer) {
            enter(&mut self.partitions, name, ((rank, REST), seq), id);
            change_under(&mut self.pairs, name, |lines| {
                enter_states(lines, prefer, (rank, seq), id);
            });
        }
    }

    /// Takes the `seq`th waiter that parked out.
    pub(super) fn unlink(
        &mut self,
        (prefer, scope): (Option<&Preference>, &PartitionScope),
        seq: u64,
    ) {
        let Some(prefer) = prefer else {
            return;
        };
        self.states
            .change(scope, |lines| leave_states(lines, prefer, (REST, seq)));
        for (name, rank) in partitions(prefer) {
            leave(&mut self.partitions, name, ((rank, REST), seq));
            change_under(&mut self.pairs, name, |lines| {
                leave_states(lines, prefer, (rank, seq));
            });
        }
    }

    /// The waiters that prefer partition `name`, `None` for an auto one, or
    /// `state` and may take from it, in the order they are woken in. One that
    /// prefers both comes again, by a worse rank than its own ([`rank`]).
    pub(super) fn iter(
        &self,
        name: Option<&[u8]>,
        state: &[u8],
    ) -> impl Iterator<Item = (Rank, usize)> + '_ {
        let pairs = name.and_then(|name| self.pairs.get(name)?.get(state));
        let alone = name.and_then(|name| self.partitions.get(name));
        merged(pairs, alone)
            .chain(self.states.iter(name, state))
            .map(|((rank, _), id)| (rank, id))
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.partitions.is_empty() && self.states.is_empty() && self.pairs.is_empty()
    }
}
