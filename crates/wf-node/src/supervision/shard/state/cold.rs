//! Finished Flows on disk (ADR-016).
//!
//! A Flow that turns terminal is encoded at the end of its round (record,
//! fields and history: the after-image encoding) and handed to the cold
//! writer thread; once the image is durable its slot keeps only a
//! [`Stub`]: where the image is and what the indexes need without reading
//! it. Until then it stays in memory, so the shard never waits on a file. A command that names a cold Flow loads
//! it for the round ([`ShardState::warm`]); unchanged, it goes back to its
//! stub when the round ends, so reads cost no write. Scans read cold Flows
//! without keeping them ([`ShardState::seen`]). Its indexes (catalog,
//! removal schedule) stay as they were: they are computed from fields the
//! stub keeps.

use std::cell::RefCell;
use std::collections::{BTreeSet, HashSet, VecDeque};
use std::ops::Deref;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::time::Duration;

use wf_application::commands::flow::record::{RetainedKey, ValueFiles};
use wf_application::commands::queue::ServiceError;
use wf_storage::cold::{ColdQueue, ColdReader, ColdStore, Location};

use super::super::image;
use super::super::inbox::ShardInbox;
use super::events::History;
use super::kept::Files;
use super::key::KeyLookup;
use super::records::{Placed, PlacedMut, SlotId};
use super::{Entry, Key, Map, ShardState};

/// Flows removed in the same hour share files.
const HOUR_MS: u64 = 3_600_000;

pub(super) mod answer;
pub(super) mod cache;
pub(super) mod listed;
pub(super) mod names;
pub(crate) mod pace;
mod parts;
pub(super) mod settle;

use answer::HeldAnswer;
pub(super) use parts::{ExportStub, Exporting};

/// Where a Flow is.
pub(super) enum Slot {
    /// In memory.
    Hot(Box<Entry>),
    /// Loaded from its cold file for this round and unchanged.
    Warm(Box<Entry>, Stub),
    /// On disk.
    Cold(Stub),
}

/// What a finished Flow keeps in memory, in 56 bytes (ADR-026).
#[derive(Clone, Debug)]
pub(super) struct Stub {
    /// Where its image is ([`Location`]), field by field so the stub
    /// packs them with its other fields. File and offset take 32 bits,
    /// which the cold writer keeps (a file is closed once past its cap and
    /// its ids count up from the largest one on disk plus one);
    /// [`settle::stub_with_ids`] refuses a
    /// location beyond them rather than cut it.
    file: u32,
    offset: u32,
    pub(super) length: u32,
    /// Its type and state names by number ([`names::Names`]).
    pub(super) flow_type: u32,
    pub(super) state: u32,
    pub(super) updated_at: u64,
    pub(super) sequence: u64,
    pub(super) priority: u8,
    /// When the retention sweep removes it.
    pub(super) removal: u64,
    /// History events and stored values, for cleanup counts.
    pub(super) history: u32,
    pub(super) values: u32,
    /// Whether a snapshot wrote it to a stub file (ADR-021).
    pub(super) mark: listed::Mark,
    /// Whether a restart or an install restored it, so that nothing indexed its
    /// attributes yet.
    pub(super) restored: bool,
}

impl Stub {
    /// The cold file its image is in.
    pub(super) fn file(&self) -> u64 {
        u64::from(self.file)
    }

    /// Where its image is.
    pub(super) fn location(&self) -> Location {
        Location {
            file: u64::from(self.file),
            offset: u64::from(self.offset),
            length: self.length,
        }
    }
}

/// A Flow read for a scan or point read: borrowed when hot, shared when cached
/// from disk, or owned when decoded on demand.
pub(super) enum Seen<'a> {
    Here(&'a Entry),
    Cached(Arc<Entry>),
}

impl Deref for Seen<'_> {
    type Target = Entry;

    fn deref(&self) -> &Entry {
        match self {
            Self::Here(entry) => entry,
            Self::Cached(entry) => entry,
        }
    }
}

/// The cold store and writer, and the bytes of kept versions a running
/// Flow keeps in memory before they go to disk (ADR-016 phase D).
pub(crate) type Handles = (Arc<ColdStore>, Arc<ColdQueue>, (u64, Duration));

/// One shard's link to the cold files and the Flows of this round to move
/// or restore.
pub(super) struct Cold {
    pub(super) store: Arc<ColdStore>,
    pub(super) reader: RefCell<ColdReader>,
    pub(super) cache: RefCell<cache::ColdCache>,
    pub(super) queue: Arc<ColdQueue>,
    pub(super) acks: (Sender<HeldAnswer>, Receiver<HeldAnswer>),
    /// Batches sent and not answered yet, and their bytes.
    pub(super) in_flight: usize,
    pub(super) sending: usize,
    /// Kept versions a running Flow keeps in memory before they go to disk.
    pub(super) budget: u64,
    /// The holds of kept versions on disk.
    pub(super) files: Arc<dyn ValueFiles>,
    /// Flows that kept new versions this round.
    pub(super) kept: Vec<Key>,
    /// Kept versions handed to the writer and not answered yet.
    pub(super) moving: Map<Key, BTreeSet<RetainedKey>>,
    /// Flows that turned terminal and are not on their way to disk yet, in that
    /// order.
    pub(super) demote: VecDeque<Key>,
    /// Running estimate of encoded bytes per demoted Flow for slab pre-sizing.
    pub(super) last_bytes_per_item: usize,
    /// Values to put on disk (ADR-029).
    pub(super) placing: super::placed::Placing,
    /// Stubs for snapshots to write once (ADR-021).
    listed: listed::Listed,
    /// Shard inbox woken immediately when `wf-cold` posts durable answers.
    pub(super) wake: Option<Arc<ShardInbox>>,
    /// Incremented on every policy change so pre-encoded cold `FLOW.GET` cache
    /// entries refresh `indexed_state_meta` automatically (audit gap G31).
    pub(super) policy_epoch: u64,
    /// Cold files already warned about exceeding 32-bit stub bounds (capped).
    pub(super) warned_overflow_files: HashSet<u64>,
    #[cfg(test)]
    pub(super) disk_reads: std::cell::Cell<usize>,
}

impl Cold {
    #[cfg(test)]
    pub(super) fn note_disk_reads(&self, count: usize) {
        self.disk_reads
            .set(self.disk_reads.get().saturating_add(count));
    }
    /// The store, writer queue and budget, for a fresh shard on the same
    /// files.
    pub(super) fn handles(&self) -> Handles {
        (
            Arc::clone(&self.store),
            Arc::clone(&self.queue),
            (self.budget, self.placing.delay()),
        )
    }

    pub(super) fn new((store, queue, (budget, delay)): Handles) -> Self {
        Self {
            files: Arc::new(Files(Arc::clone(&store))),
            reader: RefCell::new(store.reader_handle()),
            cache: RefCell::new(cache::ColdCache::default()),
            store,
            queue,
            acks: channel(),
            in_flight: 0,
            sending: 0,
            budget,
            kept: Vec::new(),
            moving: Map::default(),
            demote: VecDeque::new(),
            last_bytes_per_item: 512,
            placing: super::placed::Placing::new(delay),
            listed: listed::Listed::default(),
            wake: None,
            policy_epoch: 0,
            warned_overflow_files: HashSet::new(),
            #[cfg(test)]
            disk_reads: std::cell::Cell::new(0),
        }
    }
}

/// The Flow a cold image holds, its key included, and its history; a
/// snapshot part carries the image as it is (ADR-022).
pub(super) fn image_parts(bytes: &[u8]) -> Option<(image::Restored, History)> {
    let (length, rest) = bytes.split_first_chunk::<4>()?;
    let length = usize::try_from(u32::from_be_bytes(*length)).ok()?;
    let (record, rest) = rest.split_at_checked(length)?;
    let (count, rest) = rest.split_first_chunk::<4>()?;
    let (last, packed) = rest.split_first_chunk::<4>()?;
    let history = History::from_packed(
        packed.to_vec(),
        u32::from_be_bytes(*count),
        u32::from_be_bytes(*last),
    )?;
    Some((image::decode_one(record)?, history))
}

/// The stored values of a Flow: payload, result, error and named values.
pub(super) fn values(entry: &Entry) -> u32 {
    let record = &entry.record;
    // Named values and every kept version count (ADR-016 phase C).
    let named = entry.meta.as_ref().map_or(0, |meta| {
        meta.values.len().saturating_add(meta.retained.len())
    });
    let count = [record.payload(), record.result(), record.error()]
        .iter()
        .flatten()
        .count()
        .saturating_add(named);
    u32::try_from(count).unwrap_or(u32::MAX)
}

impl ShardState {
    /// The Flow under `key` when it is in memory.
    pub(super) fn hot<Q: KeyLookup>(&self, key: &Q) -> Option<&Entry> {
        match self.records.get(key)? {
            Placed::Hot(entry) | Placed::Warm(entry) => Some(entry),
            Placed::Cold(_) => None,
        }
    }

    /// [`Self::hot`], to change in place.
    pub(super) fn hot_mut<Q: KeyLookup>(&mut self, key: &Q) -> Option<&mut Entry> {
        match self.records.get_mut(key)? {
            PlacedMut::Hot(entry) | PlacedMut::Warm(entry, _) => Some(entry),
            PlacedMut::Cold(_) => None,
        }
    }

    /// The stored key and Flow under `key` when it is in memory.
    pub(super) fn hot_kv<Q: KeyLookup>(&self, key: &Q) -> Option<(&Key, &Entry)> {
        match self.records.get_key_value(key)? {
            (key, Placed::Hot(entry) | Placed::Warm(entry)) => Some((key, entry)),
            (_, Placed::Cold(_)) => None,
        }
    }

    /// The Flow under `key`, read from its cold file if needed; a cold
    /// image that cannot be read reads as missing.
    pub(super) fn seen<Q: KeyLookup>(&self, key: &Q) -> Option<Seen<'_>> {
        match self.records.get(key)? {
            Placed::Hot(entry) | Placed::Warm(entry) => Some(Seen::Here(entry)),
            Placed::Cold(stub) => self
                .load_arc(key.key_parts().0, stub)
                .ok()
                .map(Seen::Cached),
        }
    }

    /// [`Self::seen`] with the stored key.
    pub(super) fn seen_kv<Q: KeyLookup>(&self, key: &Q) -> Option<(&Key, Seen<'_>)> {
        let (stored, slot) = self.records.get_key_value(key)?;
        let seen = match slot {
            Placed::Hot(entry) | Placed::Warm(entry) => Seen::Here(entry),
            Placed::Cold(stub) => Seen::Cached(self.load_arc(&stored.0, stub).ok()?),
        };
        Some((stored, seen))
    }

    pub(super) fn load(
        &self,
        partition: &wf_application::commands::queue::Partition,
        stub: &Stub,
    ) -> Result<Box<Entry>, ServiceError> {
        let unreadable = |why: &dyn std::fmt::Display| {
            tracing::warn!("a Flow on disk could not be read: {why}");
            ServiceError::Unavailable
        };
        let part_id = self.partitions.lookup(partition).unwrap_or(u32::MAX);
        let decoded = self
            .cold
            .reader
            .borrow_mut()
            .read_with(stub.location(), |bytes| {
                cache::decode_entry(bytes, stub.sequence, (stub.flow_type, stub.state, part_id))
            })
            .map_err(|error| unreadable(&error))?
            .ok_or_else(|| unreadable(&"its image did not decode"))?;
        Ok(Box::new(decoded))
    }

    /// Loads the cold Flow under `key`, if any, for this round.
    ///
    /// # Errors
    /// Its image cannot be read.
    pub(super) fn warm<Q: KeyLookup>(&mut self, key: &Q) -> Result<(), ServiceError> {
        let Some((stored, Placed::Cold(stub))) = self.records.get_key_value(key) else {
            return Ok(());
        };
        let stored = stored.clone();
        let entry = self.load(&stored.0, stub)?;
        self.records.put_warm_boxed(stored, entry);
        Ok(())
    }

    /// Takes the Flow under `key` out of its slot to change it, returning its
    /// prior hot [`SlotId`] when it was hot; its cold image, if any, is no
    /// longer used.
    pub(super) fn take_slot_with_id<Q: KeyLookup>(
        &mut self,
        key: &Q,
    ) -> Option<(Option<SlotId>, Box<Entry>)> {
        let (stored, slot_id, slot) = self.records.remove_entry_with_slot(key)?;
        let entry = match slot {
            Slot::Hot(entry) => Some(entry),
            Slot::Warm(entry, stub) => {
                // The removal the stub was given, in case the retention
                // setting changed since.
                self.expiries.remove(&(stub.removal, stub.sequence));
                self.forget(&stub);
                Some(entry)
            }
            Slot::Cold(stub) => {
                // Callers load first; a read failing now drops the Flow's
                // indexes rather than leaving them on no slot.
                let loaded = self.load(&stored.0, &stub).ok();
                if loaded.is_none() {
                    self.unindex_stub(&stored, &stub);
                }
                self.expiries.remove(&(stub.removal, stub.sequence));
                self.forget(&stub);
                loaded
            }
        }?;
        Some((slot_id, entry))
    }

    fn forget(&mut self, stub: &Stub) {
        self.unlisted(stub);
        // A failed delete leaves the file for the next restart's sweep.
        drop(self.cold.store.release(stub.file(), 1));
    }

    pub(super) fn unindex_stub(&mut self, key: &Key, stub: &Stub) {
        self.catalog_remove_id(
            (stub.flow_type, stub.state),
            &key.0,
            (stub.updated_at, stub.sequence),
        );
        self.attr_index.remove(stub.sequence, stub.updated_at);
        self.expiries.remove(&(stub.removal, stub.sequence));
    }

    /// Binds the shard inbox so `wf-cold` wakes this shard immediately once
    /// cold images/spills/placements are durable.
    pub(crate) fn bind_cold_wake(&mut self, inbox: Arc<ShardInbox>) {
        self.cold.wake = Some(inbox);
    }

    /// A stub with its type and state names numbered; none once every
    /// number is taken, or the location does not fit 32 bits.
    pub(super) fn stub(
        &mut self,
        location: Location,
        (flow_type, state): (&[u8], &[u8]),
        fields: (u64, u64, u8, u64),
        counts: (u64, u64),
    ) -> Option<Stub> {
        let ids = (self.names.id(flow_type)?, self.names.id(state)?);
        settle::stub_with_ids(location, ids, fields, counts).or_else(|| {
            let _ = self.warn_overflow_once(location);
            None
        })
    }

    pub(super) fn cold_store(&self) -> &ColdStore {
        &self.cold.store
    }

    /// The cold files this shard's stubs name.
    pub(crate) fn cold_files(&self) -> HashSet<u64> {
        self.records.stubs().map(|(_, stub)| stub.file()).collect()
    }
}
