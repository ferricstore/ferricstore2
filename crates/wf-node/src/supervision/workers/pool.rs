//! Who lives in one pool, and which partition is whose.
//!
//! Each partition keeps those who named it in the order they rank for it
//! (ADR-067, decision 2), so one that comes or goes costs a step for each
//! partition it names, however many others there are.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use wf_application::commands::flow::workers::Live;
use wf_application::commands::flow::workers::rank::{name, rank};

/// A worker's or a partition's name.
type Name = Arc<[u8]>;

/// One live worker.
struct Member {
    until_ms: u64,
    /// The partitions it named, in its order.
    named: Vec<Name>,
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
    /// Returns whether it does.
    pub(super) fn extend(&mut self, worker: &[u8], until_ms: u64, named: &[Vec<u8>]) -> bool {
        let Some(member) = self.members.get_mut(worker) else {
            return false;
        };
        let own = member.named.iter().map(AsRef::as_ref);
        let same = own.eq(named.iter().map(Vec::as_slice));
        if same {
            member.until_ms = until_ms;
        }
        same
    }

    /// `worker` comes; it was not there.
    pub(super) fn join(&mut self, worker: &[u8], until_ms: u64, named: &[Vec<u8>]) {
        let hash = name(worker);
        let worker = Name::from(worker);
        let named = named.iter().map(|partition| {
            let ranks = (rank(hash, name(partition)), Arc::clone(&worker));
            let ranked = self.ranked.entry(Name::from(partition.as_slice()));
            // One copy of the name for all who name it.
            let partition = Arc::clone(ranked.key());
            ranked.or_default().insert(ranks);
            partition
        });
        let named = named.collect();
        let member = Member { until_ms, named };
        self.members.insert(worker, member);
    }

    /// `worker` goes. Returns how many partitions it named; `None` when it was
    /// not there.
    pub(super) fn remove(&mut self, worker: &[u8]) -> Option<usize> {
        let (worker, member) = self.members.remove_entry(worker)?;
        let hash = name(&worker);
        for partition in &member.named {
            let Some(ranked) = self.ranked.get_mut(partition) else {
                continue;
            };
            ranked.remove(&(rank(hash, name(partition)), Arc::clone(&worker)));
            if ranked.is_empty() {
                self.ranked.remove(partition);
            }
        }
        Some(member.named.len())
    }

    /// Those whose time is up at `now_ms`.
    pub(super) fn over(&self, now_ms: u64) -> Vec<Name> {
        let over = self
            .members
            .iter()
            .filter(|(_, member)| member.until_ms <= now_ms);
        over.map(|(worker, _)| Arc::clone(worker)).collect()
    }

    /// When the next one's time is up.
    pub(super) fn next_ms(&self) -> Option<u64> {
        self.members.values().map(|member| member.until_ms).min()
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
        let mut assigned: HashMap<&Name, u64> = HashMap::new();
        for (_, worker) in self.ranked.values().filter_map(BTreeSet::last) {
            let own = assigned.entry(worker).or_default();
            *own = own.saturating_add(1);
        }
        let first = self.members.iter().take(limit);
        first
            .map(|(worker, member)| Live {
                worker: worker.to_vec(),
                expires_in_ms: member.until_ms.saturating_sub(now_ms),
                assigned: assigned.get(worker).copied().unwrap_or(0),
            })
            .collect()
    }
}
