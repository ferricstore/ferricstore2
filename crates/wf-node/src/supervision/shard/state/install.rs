//! Installing a portable image (ADR-018 phase 3, [`super::export`]) into a
//! shard. The Flows the shard had go first (ADR-054): a member that is sent
//! a snapshot has as many as the snapshot, and a machine sized for one set
//! has no room for both. The image comes a block at a time, and its finished
//! Flows move to the shard's own cold files as they arrive. An install skips
//! a finished Flow that left.
//!
//! An install that breaks off leaves the shard with no Flows at all, so it
//! then refuses every request until one succeeds: its member's consensus
//! core stops on the failure, and the node with it (ADR-046).

use std::collections::HashSet;
use std::time::Duration;

use wf_storage::cold::Location;

use super::super::Part;
use super::super::image::{blocks, listed};
use super::cold::pace::Pace;
use super::{ShardState, cold, flow_key};

/// How long an install waits for finished Flows and big values on their way
/// to disk.
const COOL_WAIT: Duration = Duration::from_secs(60);

/// Whether a shard has the Flows it should.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Contents {
    Whole,
    /// An install took them and broke off before it gave others.
    BrokenOff,
}

impl ShardState {
    /// Restores the finished Flow whose cold image a part carried.
    fn restore_finished(&mut self, image: &[u8]) -> Option<()> {
        let (restored, history) = cold::form::image_parts(image)?;
        let key = flow_key(restored.partition, restored.id);
        let meta = restored.meta.map(Box::new);
        self.reinstate(key, (restored.record, restored.priority, meta, history));
        Some(())
    }

    /// Moves the finished Flows and big values installed so far to disk once
    /// enough, a block of `bytes` more, was.
    pub(super) fn cool_install(&mut self, pace: &mut Pace, bytes: usize) {
        if let Some(due) = pace.arrived(bytes) {
            self.cool_noted_by(Some(due.noted_by));
            if due.wait {
                self.settle_noted_by(Some(due.noted_by), COOL_WAIT);
            }
        }
    }

    /// Settles in-flight cold writes and releases every stub hold owned by
    /// this shard before its Flows are discarded. Any answer buffered after
    /// timeout or arriving after the receiver drops releases its holds via
    /// `HeldAnswer`, and hot `FlowValue::OnDisk` / `Retained::Stored` holds release when
    /// their `StoredValue`s drop with the old shard immediately afterward.
    fn release_all_cold(&mut self) {
        self.settle_cold(COOL_WAIT);
        let mut releases: Vec<(u64, u64)> = Vec::new();
        for (_, stub) in self.records.stubs() {
            cold::answer::add_release(&mut releases, stub.file());
        }
        if !releases.is_empty() {
            drop(self.cold.store.release_batch(&releases));
        }
    }

    fn load_install(&mut self, next: &mut dyn FnMut() -> Option<Part>) -> Option<()> {
        let mut block = || match next()? {
            Part::Block(block) => Some(block),
            Part::Commit => None,
        };
        let head = blocks::head(&block()?)?;
        for value in head.shared {
            self.store_shared(
                value.partition,
                value.reference,
                value.bytes,
                value.expires_at,
            );
        }
        for (flow_type, generation, policy) in head.policies {
            self.restore_policy(&flow_type, generation, &policy).ok()?;
        }
        for (kind, name, value) in head.governance {
            self.restore_governance(kind, &name, Some(value)).ok()?;
        }
        let kept = listed::decode_section(&block()?)?;
        let gone: HashSet<(u64, Location)> = kept.gone.into_iter().collect();
        let mut pace = Pace::within(self.pressure().sending());
        loop {
            let record = block()?;
            if record.is_empty() {
                break;
            }
            self.restore(blocks::record(&record)?);
            self.cool_install(&mut pace, record.len());
        }
        loop {
            let finished = block()?;
            if finished.is_empty() {
                break;
            }
            let (removal, location, image) = listed::decode_finished(&finished)?;
            if removal >= kept.low && !gone.contains(&(removal, location)) {
                self.restore_finished(image)?;
                self.cool_install(&mut pace, finished.len());
            }
        }
        let trailer = blocks::trailer(&block()?)?;
        for stub in trailer.stubs {
            self.restore_stub(stub)?;
        }
        for holding in trailer.holdings {
            self.restore_holdings(holding.partition, holding.id, &holding.refs);
        }
        for kept in trailer.stored {
            self.restore_stored(kept.partition, kept.id, (kept.kept, kept.location));
        }
        matches!(next(), Some(Part::Commit)).then_some(())
    }

    /// Gives up every Flow and all else the shard has, but for what the node
    /// set on it: the views of its users and packs, its format level, its hold, what
    /// tells it that memory is short and the inbox its cold writes wake.
    fn empty(&mut self) {
        self.release_all_cold();
        let mut empty = Self::new(self.retention_ms, self.cold.handles());
        if self.lists_stubs() {
            empty.list_stubs();
        }
        empty.users = self.users.take();
        empty.archive.view = self.archive.view.take();
        empty.level = self.level.clone();
        empty.cold.wake.clone_from(&self.cold.wake);
        empty.on_hold = self.on_hold;
        empty.share_pressure(self.pressure());
        empty.largest = self.largest;
        *self = empty;
    }

    /// Whether the last install took this shard's Flows and gave it no
    /// others.
    pub(crate) fn broken_off(&self) -> bool {
        self.contents == Contents::BrokenOff
    }

    /// Empties the shard and fills it from the blocks `next` yields, as
    /// [`Self::export_to`] sends them, up to a commit; `None`, leaving it
    /// empty and [`Self::broken_off`], when a block does not decode or
    /// restore, or the blocks stop first.
    pub(crate) fn install_from(&mut self, next: &mut dyn FnMut() -> Option<Part>) -> Option<()> {
        self.empty();
        // The views keep what they show until the new ones are here.
        let (users, packs) = (self.users.take(), self.archive.view.take());
        if self.load_install(next).is_none() {
            self.empty();
            (self.users, self.archive.view) = (users, packs);
            self.contents = Contents::BrokenOff;
            return None;
        }
        self.pack_indexes();
        if let Some(users) = users {
            self.keep_users(users);
        }
        if let Some(packs) = packs {
            self.keep_packs(packs);
        }
        Some(())
    }
}

#[cfg(test)]
mod tests;
