//! Stubs a node's snapshots write once (ADR-021): a shard keeps the stubs
//! made since its last capture, which the next capture hands over to be
//! appended to stub files, and the stubs already written that left, which
//! each capture names for as long as a snapshot can name the file that holds
//! them ([`hand`]). A shard that leads takes no capture: it prunes them as stubs expire,
//! once the time they were removed at has passed too, and an export that finds
//! a removal scheduled behind what it pruned writes every finished Flow again.

use std::collections::BTreeMap;

use wf_storage::cold::Location;

use super::super::records::{PlacedMut, Table};
use super::super::{Key, ShardState};
use super::{HOUR_MS, Stub};

mod hand;

use hand::Handed;
pub(crate) use hand::Mark;

/// Whether a shard leads, as its stubs see it (ADR-022, ADR-046). Its
/// member adopts its copy of a follower's snapshot while it leads, which
/// names none of the shard's parts, so its store may no longer keep them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Lead {
    /// It follows, and has not led since its last export.
    #[default]
    Follows,
    /// It leads: it prunes `gone` as stubs expire, as it exports nothing to
    /// drain it, and each export it makes writes every finished Flow.
    Leads,
    /// It follows again and has not exported since it led: its next export
    /// writes every finished Flow.
    Led,
}

/// One shard's stubs between snapshots.
#[derive(Default)]
pub(in super::super) struct Listed {
    /// Whether this node's snapshots write each stub once: to stub files
    /// on a node of its own (ADR-021), to parts on a replicated member
    /// (ADR-022).
    listing: bool,
    /// Stubs made since the last capture; a key may name a stub replaced
    /// since, which is then not listed yet either.
    pub(super) fresh: Vec<Key>,
    /// Whether `fresh` lost count (it outgrew the table, or the shard led,
    /// which takes no snapshots of its own): the next capture looks for
    /// every stub not listed yet.
    pub(super) lost: bool,
    /// Stubs written to a stub file or part that left, as removal and
    /// location. A capture keeps one while its stub file exists: a snapshot
    /// names every stub file from the hour of the earliest removal it
    /// schedules, so a lower one scheduled later names the file again.
    pub(super) gone: Vec<(u64, Location)>,
    /// How many entries `gone` may hold before it is pruned: twice what the
    /// last pruning left, and never less than [`GONE_FLOOR`] (0 until the
    /// first pruning).
    pub(super) gone_limit: usize,
    /// Whether the shard leads, or led since its last export.
    pub(super) lead: Lead,
    /// One past the highest removal of a stub that left and was dropped from
    /// `gone` by an export or by a leader's expiry (ADR-022; a capture drops
    /// by file, ADR-021). A part may still hold such a stub, and a restore
    /// skips it only while its removal is before the snapshot's earliest
    /// scheduled one: an export whose earliest scheduled removal lies below
    /// this (a Flow scheduled behind what was pruned) writes every finished
    /// Flow again instead.
    pub(super) pruned_below: u64,
    /// What the last capture handed over, until its snapshot is known to be
    /// written.
    pending: Option<Handed>,
    /// The mark of the last capture's stubs.
    last: Mark,
    /// A replicated member's parts holding its finished Flows, by removal
    /// hour.
    pub(super) parts: BTreeMap<u64, Vec<u64>>,
}

/// The fewest entries `Listed::gone` grows to before expiry prunes it.
const GONE_FLOOR: usize = 256;

impl Listed {
    fn shrink_gone(&mut self) {
        let kept = self.gone.len().saturating_mul(2).max(GONE_FLOOR);
        if self.gone.capacity() > kept.saturating_mul(2) {
            self.gone.shrink_to(kept);
        }
    }

    /// Drops the stubs that left with a removal before `low`: an export (a
    /// replicated member's, ADR-022) restores none removed before the
    /// earliest removal it schedules, so none needs to name one that left.
    pub(super) fn prune_gone(&mut self, low: u64) {
        let mut highest = None;
        self.gone.retain(|(removal, _)| {
            let kept = *removal >= low;
            if !kept {
                highest = highest.max(Some(*removal));
            }
            kept
        });
        if let Some(highest) = highest {
            self.pruned_below = self.pruned_below.max(highest.saturating_add(1));
        }
        self.gone_limit = self.gone.len().saturating_mul(2).max(GONE_FLOOR);
        self.shrink_gone();
    }

    /// Drops the stubs that left from a stub file of an hour before `oldest`,
    /// the hour of the oldest stub file that exists: no snapshot can name
    /// those files again.
    pub(super) fn drop_gone_before(&mut self, oldest: u64) {
        self.gone
            .retain(|(removal, _)| *removal / HOUR_MS >= oldest);
        // An hour's worth of them goes with its file: the room goes too.
        self.shrink_gone();
    }
}

pub(super) fn stub_mut<'a>(records: &'a mut Table, key: &Key) -> Option<&'a mut Stub> {
    match records.get_mut(key)? {
        PlacedMut::Cold(stub) | PlacedMut::Warm(_, stub) => Some(stub),
        PlacedMut::Hot(_) => None,
    }
}

impl ShardState {
    /// Lists stubs for this node's snapshots from now on.
    pub(crate) fn list_stubs(&mut self) {
        self.cold.listed.listing = true;
    }

    /// Whether this node's snapshots write stubs to stub files.
    pub(in super::super) const fn lists_stubs(&self) -> bool {
        self.cold.listed.listing
    }

    /// Whether newly settled stubs are currently being tracked in `fresh`
    /// (false on the leader or once `fresh` overflowed into `lost`).
    pub(super) const fn tracks_fresh_stubs(&self) -> bool {
        self.cold.listed.listing && !self.cold.listed.lost
    }

    /// Reserves room in `fresh` for a batch of newly settled stubs.
    pub(super) fn reserve_listed(&mut self, extra: usize) {
        let listed = &mut self.cold.listed;
        if listed.listing && !listed.lost {
            listed.fresh.reserve(extra);
        }
    }

    /// Counts the stub just made under `key` for the next capture.
    pub(super) fn listed(&mut self, key: Key) {
        let listed = &mut self.cold.listed;
        if !listed.listing || listed.lost {
            return;
        }
        listed.fresh.push(key);
        // Without snapshots it would only grow.
        if listed.fresh.len() > self.records.len().saturating_add(1024) {
            listed.fresh = Vec::new();
            listed.lost = true;
        }
    }

    /// The shard leads (ADR-022): it counts no new stubs, and the first
    /// capture after it follows again looks for every stub not listed. Its
    /// exports while it leads, and its first once it follows, write every
    /// finished Flow again (ADR-046).
    pub(crate) fn lead(&mut self) {
        let listed = &mut self.cold.listed;
        if listed.listing {
            listed.fresh = Vec::new();
            listed.lost = true;
            listed.lead = Lead::Leads;
        }
    }

    /// The shard follows again: its exports drain what left.
    pub(crate) fn follow(&mut self) {
        let listed = &mut self.cold.listed;
        if listed.lead == Lead::Leads {
            listed.lead = Lead::Led;
        }
    }

    /// The stubs made since the last capture, or every stub not listed yet
    /// when the count was lost.
    pub(super) fn take_fresh(&mut self) -> Vec<Key> {
        if !std::mem::take(&mut self.cold.listed.lost) {
            return std::mem::take(&mut self.cold.listed.fresh);
        }
        self.cold.listed.fresh = Vec::new();
        self.records
            .stubs()
            .filter(|(_, stub)| !stub.mark.listed())
            .map(|(key, _)| key.clone())
            .collect()
    }

    /// Notes a stub that leaves, so snapshots no longer restore it.
    pub(in super::super) fn unlisted(&mut self, stub: &Stub) {
        if !stub.mark.listed() {
            return;
        }
        let listed = &mut self.cold.listed;
        let left = (stub.removal, stub.location());
        match &mut listed.pending {
            // In no stub file unless that capture's snapshot is written.
            Some(handed) if handed.mark == stub.mark => handed.left.push(left),
            _ => listed.gone.push(left),
        }
    }

    /// Prunes the stubs that left once `now` has passed their removal, after
    /// an expiry at `now`. An export drains them (a capture does not, ADR-021), and a shard
    /// that leads takes none: a follower that became leader would keep every stub it
    /// expires. Only a removal before `now` and before every one still
    /// scheduled goes: a stub removed early (rewound, replaced) has a
    /// removal still ahead, and a Flow finishing later is scheduled no
    /// earlier than `now` (one scheduled behind the clock is found by the
    /// export, see `pruned_below`).
    pub(in super::super) fn prune_gone(&mut self, now: u64) {
        let listed = &self.cold.listed;
        if listed.lead != Lead::Leads || listed.gone.len() < listed.gone_limit.max(GONE_FLOOR) {
            return;
        }
        let low = self
            .expiries
            .first_key_value()
            .map_or(now, |((removal, _), _)| (*removal).min(now));
        self.cold.listed.prune_gone(low);
    }

    /// How many stubs that left a snapshot may still name.
    #[cfg(test)]
    pub(crate) fn gone_count(&self) -> usize {
        let listed = &self.cold.listed;
        let handed = listed.pending.as_ref();
        listed.gone.len() + handed.map_or(0, |handed| handed.left.len())
    }

    /// A stub restored from a stub file that had left before the snapshot.
    pub(crate) fn stub_gone(&mut self, removal: u64, location: Location) {
        self.cold.listed.gone.push((removal, location));
    }
}

#[cfg(test)]
mod tests;
