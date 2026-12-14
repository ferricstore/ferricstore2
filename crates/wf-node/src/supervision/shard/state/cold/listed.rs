//! Stubs a node's snapshots write once (ADR-021): a shard keeps the stubs
//! made since its last capture, which the next capture hands over to be
//! appended to stub files, and the stubs already written that left, which
//! each capture names for as long as a snapshot can name the file that holds
//! them. A shard that leads takes no capture: it prunes them as stubs expire,
//! once the time they were removed at has passed too, and an export that finds
//! a removal scheduled behind what it pruned writes every finished Flow again.

use std::collections::BTreeMap;

use wf_storage::cold::Location;

use super::super::super::image::{self, StubEntry};
use super::super::records::{PlacedMut, Table};
use super::super::{Key, ShardState};
use super::names::Names;
use super::{HOUR_MS, Stub};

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
    /// Whether the shard leads (ADR-022): only a leader prunes `gone` as
    /// stubs expire, as it exports nothing to drain it.
    pub(super) leading: bool,
    /// One past the highest removal of a stub that left and was dropped from
    /// `gone` by an export or by a leader's expiry (ADR-022; a capture drops
    /// by file, ADR-021). A part may still hold such a stub, and a restore
    /// skips it only while its removal is before the snapshot's earliest
    /// scheduled one: an export whose earliest scheduled removal lies below
    /// this (a Flow scheduled behind what was pruned) writes every finished
    /// Flow again instead.
    pub(super) pruned_below: u64,
    /// The stubs the last capture handed over, until its snapshot is known
    /// to be written.
    pending: Option<(u64, Vec<Key>)>,
    /// A replicated member's parts holding its finished Flows, by removal
    /// hour.
    pub(super) parts: BTreeMap<u64, Vec<u64>>,
}

/// The fewest entries `Listed::gone` grows to before expiry prunes it.
const GONE_FLOOR: usize = 256;

impl Listed {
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
    }

    /// Drops the stubs that left from a stub file of an hour before `oldest`,
    /// the hour of the oldest stub file that exists: no snapshot can name
    /// those files again.
    pub(super) fn drop_gone_before(&mut self, oldest: u64) {
        self.gone
            .retain(|(removal, _)| *removal / HOUR_MS >= oldest);
        // An hour's worth of them goes with its file: the room goes too.
        let kept = self.gone.len().saturating_mul(2).max(GONE_FLOOR);
        if self.gone.capacity() > kept.saturating_mul(2) {
            self.gone.shrink_to(kept);
        }
    }
}

/// A shard's stubs for one snapshot: its image's section, and the chunks
/// of new stubs to append, by removal hour.
pub(crate) struct Stubs {
    pub(crate) section: Vec<u8>,
    pub(crate) chunks: Vec<(u64, Vec<u8>)>,
    /// The hour of the earliest removal the shard has scheduled.
    pub(crate) low_hour: u64,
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
    /// capture after it follows again looks for every stub not listed.
    pub(crate) fn lead(&mut self) {
        let listed = &mut self.cold.listed;
        if listed.listing {
            listed.fresh = Vec::new();
            listed.lost = true;
            listed.leading = true;
        }
    }

    /// The shard follows again: its exports drain what left.
    pub(crate) fn follow(&mut self) {
        self.cold.listed.leading = false;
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
            .filter(|(_, stub)| !stub.listed)
            .map(|(key, _)| key.clone())
            .collect()
    }

    /// Notes a stub that leaves, so snapshots no longer restore it.
    pub(in super::super) fn unlisted(&mut self, stub: &Stub) {
        if stub.listed {
            self.cold.listed.gone.push((stub.removal, stub.location()));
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
        if !listed.leading || listed.gone.len() < listed.gone_limit.max(GONE_FLOOR) {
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
        self.cold.listed.gone.len()
    }

    /// A stub restored from a stub file that had left before the snapshot.
    pub(crate) fn stub_gone(&mut self, removal: u64, location: Location) {
        self.cold.listed.gone.push((removal, location));
    }

    /// This shard's stubs for snapshot `snapshot`, told the last snapshot
    /// `written` and the hour of the `oldest` stub file that exists: the
    /// stubs of a capture whose snapshot was not written are handed over
    /// again.
    pub(crate) fn capture_stubs(
        &mut self,
        (snapshot, written): (u64, Option<u64>),
        oldest: u64,
    ) -> Option<Stubs> {
        if let Some((id, keys)) = self.cold.listed.pending.take()
            && written.is_none_or(|written| written < id)
        {
            self.hand_again(keys);
        }
        let listed = &mut self.cold.listed;
        let low = self
            .expiries
            .first_key_value()
            .map_or(u64::MAX, |((removal, _), _)| *removal);
        listed.drop_gone_before(oldest);
        // Each new stub encoded into its hour's chunk, after room for the
        // chunk's count.
        let mut hours: BTreeMap<u64, (u64, Vec<u8>)> = BTreeMap::new();
        let mut handed = Vec::new();
        let mut failed = false;
        let fresh = self.take_fresh();
        let (listed, names) = (&mut self.cold.listed, &self.names);
        for key in fresh {
            let Some(stub) = stub_mut(&mut self.records, &key).filter(|stub| !stub.listed) else {
                continue;
            };
            let (count, chunk) = hours
                .entry(stub.removal / HOUR_MS)
                .or_insert_with(|| (0, vec![0; 8]));
            let encoded =
                entry(&key, stub, names).and_then(|entry| image::encode_stub(chunk, &entry));
            if encoded.is_none() {
                failed = true;
                listed.fresh.push(key);
                continue;
            }
            stub.listed = true;
            *count = count.saturating_add(1);
            handed.push(key);
        }
        // Written again by the next capture unless this snapshot is.
        listed.pending = Some((snapshot, handed));
        if failed {
            return None;
        }
        let chunks = hours
            .into_iter()
            .map(|(hour, (count, mut chunk))| {
                if let Some(head) = chunk.get_mut(..8) {
                    head.copy_from_slice(&count.to_be_bytes());
                }
                (hour, chunk)
            })
            .collect();
        // A restore skips every stub removed before `low` and lists it as
        // gone again: only the stubs that left from `low` on are written.
        let outliving: Vec<(u64, Location)> = self
            .cold
            .listed
            .gone
            .iter()
            .filter(|(removal, _)| *removal >= low)
            .copied()
            .collect();
        let mut section = Vec::new();
        image::listed::encode(&mut section, low, &outliving)?;
        Some(Stubs {
            section,
            chunks,
            low_hour: low / HOUR_MS,
        })
    }
}

impl ShardState {
    /// The stubs of a capture whose snapshot was not written, for the next.
    fn hand_again(&mut self, keys: Vec<Key>) {
        for key in keys {
            if let Some(stub) = stub_mut(&mut self.records, &key).filter(|stub| stub.listed) {
                stub.listed = false;
                self.cold.listed.fresh.push(key);
            }
        }
    }
}

/// A stub as images encode it, with its names.
fn entry<'a>(key: &'a Key, stub: &Stub, names: &'a Names) -> Option<StubEntry<'a>> {
    Some((
        (&key.0, key.1.as_slice()),
        stub.location(),
        (&**names.name(stub.flow_type)?, &**names.name(stub.state)?),
        (stub.updated_at, stub.priority, stub.removal),
        (u64::from(stub.history), u64::from(stub.values)),
    ))
}

#[cfg(test)]
mod tests {
    use wf_storage::cold::Location;

    use super::{GONE_FLOOR, Listed};

    fn leaving(removal: u64) -> (u64, Location) {
        let location = Location {
            file: 1,
            offset: removal,
            length: 40,
        };
        (removal, location)
    }

    fn removals(listed: &Listed) -> Vec<u64> {
        listed.gone.iter().map(|(removal, _)| *removal).collect()
    }

    /// A stub that left with a removal at or after the earliest still
    /// scheduled stays named: a snapshot would restore it from its stub file.
    #[test]
    fn pruning_keeps_the_stubs_that_left_from_the_earliest_removal_on() {
        let mut listed = Listed {
            gone: [10, 49, 50, 900].map(leaving).to_vec(),
            ..Listed::default()
        };
        listed.prune_gone(50);
        assert_eq!(removals(&listed), vec![50, 900]);
        assert_eq!(listed.gone_limit, GONE_FLOOR);
    }

    /// What pruning dropped is remembered as one past its highest removal,
    /// which only rises, and nothing dropped leaves it alone.
    #[test]
    fn pruning_remembers_one_past_the_highest_removal_it_dropped() {
        let mut listed = Listed {
            gone: [10, 49, 50].map(leaving).to_vec(),
            ..Listed::default()
        };
        listed.prune_gone(50);
        assert_eq!(listed.pruned_below, 50);
        listed.prune_gone(50);
        assert_eq!(listed.pruned_below, 50, "nothing was dropped");
        listed.gone = vec![leaving(5)];
        listed.prune_gone(6);
        assert_eq!(listed.pruned_below, 50, "a lower removal does not lower it");
        listed.gone = vec![leaving(80)];
        listed.prune_gone(100);
        assert_eq!(listed.pruned_below, 81);
    }

    /// Nothing scheduled means every stub that left is behind: all go.
    #[test]
    fn pruning_with_nothing_scheduled_drops_them_all() {
        let mut listed = Listed {
            gone: [10, 900].map(leaving).to_vec(),
            ..Listed::default()
        };
        listed.prune_gone(u64::MAX);
        assert_eq!(removals(&listed), Vec::<u64>::new());
    }

    /// What pruning cannot drop is not pruned again at every stub that
    /// leaves: the next pruning waits for twice as many entries.
    #[test]
    fn the_next_pruning_waits_for_twice_what_one_left() {
        let mut listed = Listed {
            gone: (1_000..1_300_u64).map(leaving).collect(),
            ..Listed::default()
        };
        listed.prune_gone(0);
        assert_eq!(listed.gone.len(), 300);
        assert_eq!(listed.gone_limit, 600);
    }
}
