//! Stubs a node's snapshots write once (ADR-021): a shard keeps the stubs
//! made since its last capture, which the next capture hands over to be
//! appended to stub files, and the stubs already written that left, which
//! each capture names until the shard's earliest scheduled removal passes
//! them.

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
    /// location.
    pub(super) gone: Vec<(u64, Location)>,
    /// The stubs the last capture handed over, until its snapshot is known
    /// to be written.
    pending: Option<(u64, Vec<Key>)>,
    /// A replicated member's parts holding its finished Flows, by removal
    /// hour.
    pub(super) parts: BTreeMap<u64, Vec<u64>>,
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

    /// A stub restored from a stub file that had left before the snapshot.
    pub(crate) fn stub_gone(&mut self, removal: u64, location: Location) {
        self.cold.listed.gone.push((removal, location));
    }

    /// This shard's stubs for snapshot `snapshot`, told the last snapshot
    /// `written`: the stubs of a capture whose snapshot was not written are
    /// handed over again.
    pub(crate) fn capture_stubs(&mut self, snapshot: u64, written: Option<u64>) -> Option<Stubs> {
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
        listed.gone.retain(|(removal, _)| *removal >= low);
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
        let mut section = Vec::new();
        image::listed::encode(&mut section, low, &self.cold.listed.gone)?;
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
