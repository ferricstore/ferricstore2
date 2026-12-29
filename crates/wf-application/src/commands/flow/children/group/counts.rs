//! How many children of a group are in each state, and what the group takes of
//! its parent's size (ADR-055), kept as they change so that no child is looked
//! at again.

use super::super::super::pages::{Pages, Weigh};
use super::{ChildGroup, ChildResult};

type Texts = Pages<Vec<u8>, Vec<u8>>;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct StatusCounts {
    pub(super) running: u64,
    pub(super) completed: u64,
    pub(super) failed: u64,
    pub(super) cancelled: u64,
    /// What finishing the children still running adds to the group.
    awaited: usize,
}

/// What finishing one child adds: a status and a reference to a result, which
/// names the child and its partition.
fn awaits(id: &[u8], partition: Option<&Vec<u8>>) -> usize {
    id.len()
        .saturating_mul(3)
        .saturating_add(partition.map_or(0, Vec::len))
        .saturating_add(112)
}

impl StatusCounts {
    /// The counts of a group whose children are these.
    pub(super) fn of(children: &Texts, partitions: &Texts) -> Self {
        let mut counts = Self::default();
        for (id, status) in children {
            counts.add(status, awaits(id, partitions.get(id)));
        }
        counts
    }

    const fn slot(&mut self, status: &[u8]) -> Option<&mut u64> {
        match status {
            b"running" => Some(&mut self.running),
            b"completed" => Some(&mut self.completed),
            b"failed" => Some(&mut self.failed),
            b"cancelled" => Some(&mut self.cancelled),
            _ => None,
        }
    }

    fn add(&mut self, status: &[u8], awaits: usize) {
        if let Some(slot) = self.slot(status) {
            *slot = slot.saturating_add(1);
        }
        if status == b"running" {
            self.awaited = self.awaited.saturating_add(awaits);
        }
    }

    fn remove(&mut self, status: &[u8], awaits: usize) {
        if let Some(slot) = self.slot(status) {
            *slot = slot.saturating_sub(1);
        }
        if status == b"running" {
            self.awaited = self.awaited.saturating_sub(awaits);
        }
    }

    pub(super) const fn terminal(self) -> u64 {
        self.completed
            .saturating_add(self.failed)
            .saturating_add(self.cancelled)
    }
}

impl Weigh for ChildResult {
    fn weight(&self) -> usize {
        let references = [&self.1, &self.2].map(|value| value.as_ref().map_or(0, Vec::len));
        references
            .into_iter()
            .fold(self.0.len(), usize::saturating_add)
    }
}

/// No less than the group takes in a record of its parent, and what the
/// children still running will add.
impl Weigh for ChildGroup {
    fn weight(&self) -> usize {
        let (ids, _) = self.children.weight();
        let (_, partitions) = self.child_partitions.weight();
        let (ended, results) = self.results.weight();
        let each = self.children.len().saturating_add(self.results.len());
        [
            // The id, the status and the partition, by id again.
            ids.saturating_mul(2),
            partitions,
            ended,
            results,
            each.saturating_mul(64),
            self.success.len(),
            self.failure.len(),
            self.request_hash.len(),
            512,
            self.awaited(),
        ]
        .into_iter()
        .fold(0, usize::saturating_add)
    }
}

impl ChildGroup {
    /// What finishing the children still running adds to the group: a status
    /// and a reference to a result each.
    #[must_use]
    pub const fn awaited(&self) -> usize {
        self.counts.awaited
    }

    /// Counts `child` as it is.
    pub(super) fn count_in(&mut self, child: &[u8]) {
        if let Some(status) = self.children.get(child) {
            let awaits = awaits(child, self.child_partitions.get(child));
            self.counts.add(status, awaits);
        }
    }

    /// Counts `child` no more, before it changes.
    pub(super) fn count_out(&mut self, child: &[u8]) {
        if let Some(status) = self.children.get(child) {
            let awaits = awaits(child, self.child_partitions.get(child));
            self.counts.remove(status, awaits);
        }
    }
}
