//! Who lives in one pool, and which partition is whose.
//!
//! Each partition keeps those who named it in the order they rank for it
//! (ADR-067, decision 2), so one that comes or goes costs a step for each
//! partition it names, however many others there are.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use wf_application::commands::flow::workers::Live;
use wf_application::commands::flow::workers::rank::{name, rank};

/// The name of a pool, a worker or a partition.
pub(super) type Name = Arc<[u8]>;

/// One live worker.
struct Member {
    until_ms: u64,
    /// The partitions it named, in its order.
    named: Vec<Name>,
    /// How many of them are its own.
    assigned: u64,
}

/// One that went: until when it would have lived, and how many partitions it
/// named.
pub(super) struct Gone {
    pub(super) until_ms: u64,
    pub(super) named: usize,
}

/// The live workers of a pool.
#[derive(Default)]
pub(super) struct Pool {
    members: BTreeMap<Name, Member>,
    /// Those who named each partition by how they rank for it; the last has it.
    ranked: HashMap<Name, BTreeSet<(u64, Name)>>,
    /// Grows with each change of who lives or what they name.
    pub(super) epoch: u64,
    /// The longest a worker of the pool said it lives.
    pub(super) longest_ms: u64,
}

impl Pool {
    pub(super) fn len(&self) -> usize {
        self.members.len()
    }

    /// How many partitions `worker` named; `None` when it does not live.
    pub(super) fn named(&self, worker: &[u8]) -> Option<usize> {
        self.members.get(worker).map(|member| member.named.len())
    }

    /// Lets `worker` live until `until_ms` if it lives and names just these.
    /// Returns until when it lived before, if so.
    pub(super) fn extend(
        &mut self,
        worker: &[u8],
        until_ms: u64,
        named: &[Vec<u8>],
    ) -> Option<u64> {
        let member = self.members.get_mut(worker)?;
        let own = member.named.iter().map(AsRef::as_ref);
        own.eq(named.iter().map(Vec::as_slice))
            .then(|| std::mem::replace(&mut member.until_ms, until_ms))
    }

    /// `worker` comes; it was not there.
    pub(super) fn join(&mut self, worker: &Name, until_ms: u64, named: &[Vec<u8>]) {
        let hash = name(worker);
        let mut member = Member {
            until_ms,
            named: Vec::with_capacity(named.len()),
            assigned: 0,
        };
        for partition in named {
            // One copy of the name for all who name it.
            let known = self.ranked.get_key_value(partition.as_slice());
            let partition = known.map_or_else(
                || Name::from(partition.as_slice()),
                |(known, _)| Arc::clone(known),
            );
            let ranks = (rank(hash, name(&partition)), Arc::clone(worker));
            let ranked = self.ranked.entry(Arc::clone(&partition)).or_default();
            let before = ranked.last().filter(|first| **first < ranks);
            let before = before.map(|(_, worker)| Arc::clone(worker));
            let takes = before.is_some() || ranked.is_empty();
            ranked.insert(ranks);
            if takes {
                member.assigned = member.assigned.saturating_add(1);
            }
            if let Some(other) = before.and_then(|other| self.members.get_mut(&other)) {
                other.assigned = other.assigned.saturating_sub(1);
            }
            member.named.push(partition);
        }
        self.members.insert(Arc::clone(worker), member);
    }

    /// `worker` goes; `None` when it was not there.
    pub(super) fn remove(&mut self, worker: &[u8]) -> Option<Gone> {
        let (worker, member) = self.members.remove_entry(worker)?;
        let hash = name(&worker);
        for partition in &member.named {
            let Some(ranked) = self.ranked.get_mut(partition) else {
                continue;
            };
            let ranks = (rank(hash, name(partition)), Arc::clone(&worker));
            let had = ranked.last() == Some(&ranks);
            ranked.remove(&ranks);
            let next = ranked.last().filter(|_| had);
            let next = next.and_then(|(_, next)| self.members.get_mut(next));
            if let Some(next) = next {
                next.assigned = next.assigned.saturating_add(1);
            }
            if ranked.is_empty() {
                self.ranked.remove(partition);
            }
        }
        Some(Gone {
            until_ms: member.until_ms,
            named: member.named.len(),
        })
    }

    /// Who has `partition`.
    fn owner(&self, partition: &[u8]) -> Option<&Name> {
        let (_, worker) = self.ranked.get(partition)?.last()?;
        Some(worker)
    }

    /// The partitions that are `worker`'s own, in its order.
    pub(super) fn own(&self, worker: &[u8]) -> Vec<Vec<u8>> {
        let Some(member) = self.members.get(worker) else {
            return Vec::new();
        };
        let named = member.named.iter();
        named
            .filter(|partition| self.owner(partition).is_some_and(|own| **own == *worker))
            .map(|partition| partition.to_vec())
            .collect()
    }

    /// The first `limit` by name.
    pub(super) fn list(&self, limit: usize, now_ms: u64) -> Vec<Live> {
        let first = self.members.iter().take(limit);
        first
            .map(|(worker, member)| Live {
                worker: worker.to_vec(),
                expires_in_ms: member.until_ms.saturating_sub(now_ms),
                assigned: member.assigned,
            })
            .collect()
    }
}
