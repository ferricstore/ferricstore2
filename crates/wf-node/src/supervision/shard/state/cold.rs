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

use std::collections::{BTreeSet, HashSet};
use std::ops::Deref;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::time::Duration;

use wf_application::commands::flow::record::{RetainedKey, ValueFiles};
use wf_application::commands::queue::ServiceError;
use wf_storage::cold::{ColdQueue, ColdStore, Location};

use super::super::image::{self, Kept};
use super::events::History;
use super::kept::{Files, Moved};
use super::records::{Placed, PlacedMut};
use super::{Entry, Key, Map, Parts, ShardState};

/// Flows removed in the same hour share files.
const HOUR_MS: u64 = 3_600_000;

mod listed;
mod names;
mod parts;
mod settle;

pub(super) use parts::Exporting;
use settle::Ack;

/// Where a Flow is.
pub(super) enum Slot {
    /// In memory.
    Hot(Box<Entry>),
    /// Loaded from its cold file for this round and unchanged.
    Warm(Box<Entry>, Stub),
    /// On disk.
    Cold(Stub),
}

/// What a finished Flow keeps in memory, in 64 bytes (ADR-026).
#[derive(Clone, Debug)]
pub(super) struct Stub {
    /// Where its image is ([`Location`]), field by field so the stub
    /// packs them with its other fields.
    pub(super) file: u64,
    pub(super) offset: u64,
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
    pub(super) listed: bool,
}

impl Stub {
    /// Where its image is.
    pub(super) const fn location(&self) -> Location {
        Location {
            file: self.file,
            offset: self.offset,
            length: self.length,
        }
    }
}

/// A Flow read for a scan: borrowed when in memory, decoded when cold.
pub(super) enum Seen<'a> {
    Here(&'a Entry),
    Loaded(Box<Entry>),
}

impl Deref for Seen<'_> {
    type Target = Entry;

    fn deref(&self) -> &Entry {
        match self {
            Self::Here(entry) => entry,
            Self::Loaded(entry) => entry,
        }
    }
}

/// What the cold writer answers a shard: finished Flows' images, or kept
/// versions (ADR-016 phase D), now durable.
pub(super) enum Answer {
    Cold(Vec<Ack>),
    Kept(Vec<Moved>),
    Placed(Vec<super::placed::Moving>),
}

/// The cold store and writer, and the bytes of kept versions a running
/// Flow keeps in memory before they go to disk (ADR-016 phase D).
pub(crate) type Handles = (Arc<ColdStore>, Arc<ColdQueue>, (u64, Duration));

/// One shard's link to the cold files and the Flows of this round to move
/// or restore.
pub(super) struct Cold {
    pub(super) store: Arc<ColdStore>,
    pub(super) queue: Arc<ColdQueue>,
    pub(super) acks: (Sender<Answer>, Receiver<Answer>),
    /// Batches sent and not answered yet.
    pub(super) in_flight: usize,
    /// Kept versions a running Flow keeps in memory before they go to disk.
    pub(super) budget: u64,
    /// The holds of kept versions on disk.
    pub(super) files: Arc<dyn ValueFiles>,
    /// Flows that kept new versions this round.
    pub(super) kept: Vec<Key>,
    /// Kept versions handed to the writer and not answered yet.
    pub(super) moving: Map<Key, BTreeSet<RetainedKey>>,
    /// Flows that turned terminal this round.
    pub(super) demote: Vec<Key>,
    /// Values to put on disk (ADR-029).
    pub(super) placing: super::placed::Placing,
    /// One shared copy of each type and state name.
    names: names::Names,
    /// Stubs for snapshots to write once (ADR-021).
    listed: listed::Listed,
}

impl Cold {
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
            store,
            queue,
            acks: channel(),
            in_flight: 0,
            budget,
            kept: Vec::new(),
            moving: Map::default(),
            demote: Vec::new(),
            placing: super::placed::Placing::new(delay),
            names: names::Names::default(),
            listed: listed::Listed::default(),
        }
    }
}

/// A cold image: the record's after-image without history, as a `u32`
/// length and bytes, then the packed history as it is in memory (event
/// count and newest offset as `u32`, then its bytes), so a Flow goes to
/// disk without decoding and encoding its events again.
fn encode(key: &Key, entry: &Entry, store: &ColdStore) -> Option<Vec<u8>> {
    // Kept versions on disk are read back: a cold image holds the whole
    // Flow, and the files they were in can go.
    let record = image::encode_one(
        &key.0,
        &key.1,
        entry.priority,
        (&entry.record, entry.meta.as_deref(), None),
        Kept::All(store),
    )?;
    let (packed, count, last) = entry.history.packed();
    let mut out = Vec::with_capacity(record.len().saturating_add(packed.len()).saturating_add(12));
    out.extend_from_slice(&u32::try_from(record.len()).ok()?.to_be_bytes());
    out.extend_from_slice(&record);
    out.extend_from_slice(&count.to_be_bytes());
    out.extend_from_slice(&last.to_be_bytes());
    out.extend_from_slice(packed);
    Some(out)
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

/// The Flow a cold image holds, with the creation `sequence` its stub kept.
fn decode(bytes: &[u8], sequence: u64) -> Option<Box<Entry>> {
    let (restored, history) = image_parts(bytes)?;
    Some(Box::new(Entry {
        record: restored.record,
        priority: restored.priority,
        sequence,
        meta: restored.meta.map(Box::new),
        history,
    }))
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
    pub(super) fn hot(&self, key: &Parts) -> Option<&Entry> {
        match self.records.get(key)? {
            Placed::Hot(entry) | Placed::Warm(entry, _) => Some(entry),
            Placed::Cold(_) => None,
        }
    }

    /// [`Self::hot`], to change in place.
    pub(super) fn hot_mut(&mut self, key: &Parts) -> Option<&mut Entry> {
        match self.records.get_mut(key)? {
            PlacedMut::Hot(entry) | PlacedMut::Warm(entry, _) => Some(entry),
            PlacedMut::Cold(_) => None,
        }
    }

    /// The stored key and Flow under `key` when it is in memory.
    pub(super) fn hot_kv(&self, key: &Parts) -> Option<(&Key, &Entry)> {
        match self.records.get_key_value(key)? {
            (key, Placed::Hot(entry) | Placed::Warm(entry, _)) => Some((key, entry)),
            (_, Placed::Cold(_)) => None,
        }
    }

    /// The Flow under `key`, read from its cold file if needed; a cold
    /// image that cannot be read reads as missing.
    pub(super) fn seen(&self, key: &Parts) -> Option<Seen<'_>> {
        match self.records.get(key)? {
            Placed::Hot(entry) | Placed::Warm(entry, _) => Some(Seen::Here(entry)),
            Placed::Cold(stub) => self.load(stub).ok().map(Seen::Loaded),
        }
    }

    /// [`Self::seen`] with the stored key.
    pub(super) fn seen_kv(&self, key: &Parts) -> Option<(&Key, Seen<'_>)> {
        let (stored, slot) = self.records.get_key_value(key)?;
        let seen = match slot {
            Placed::Hot(entry) | Placed::Warm(entry, _) => Seen::Here(entry),
            Placed::Cold(stub) => Seen::Loaded(self.load(stub).ok()?),
        };
        Some((stored, seen))
    }

    pub(super) fn load(&self, stub: &Stub) -> Result<Box<Entry>, ServiceError> {
        let unreadable = |why: &dyn std::fmt::Display| {
            tracing::warn!("a Flow on disk could not be read: {why}");
            ServiceError::Unavailable
        };
        let bytes = self
            .cold
            .store
            .read(stub.location())
            .map_err(|error| unreadable(&error))?;
        decode(&bytes, stub.sequence).ok_or_else(|| unreadable(&"its image did not decode"))
    }

    /// Loads the cold Flow under `key`, if any, for this round.
    ///
    /// # Errors
    /// Its image cannot be read.
    pub(super) fn warm(&mut self, key: &Parts) -> Result<(), ServiceError> {
        let Some((stored, Placed::Cold(stub))) = self.records.get_key_value(key) else {
            return Ok(());
        };
        let stored = stored.clone();
        let entry = self.load(stub)?;
        self.records.put_warm(stored, entry);
        Ok(())
    }

    /// Takes the Flow under `key` out of its slot to change it; its cold
    /// image, if any, is no longer used.
    pub(super) fn take_slot(&mut self, key: &Parts) -> Option<Box<Entry>> {
        let (stored, slot) = self.records.remove_entry(key)?;
        match slot {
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
                let loaded = self.load(&stub).ok();
                if loaded.is_none() {
                    self.unindex_stub(&stored, &stub);
                }
                self.expiries.remove(&(stub.removal, stub.sequence));
                self.forget(&stub);
                loaded
            }
        }
    }

    fn forget(&mut self, stub: &Stub) {
        self.unlisted(stub);
        // A failed delete leaves the file for the next restart's sweep.
        drop(self.cold.store.release(stub.file, 1));
    }

    fn unindex_stub(&mut self, key: &Key, stub: &Stub) {
        let names = &self.cold.names;
        if let (Some(flow_type), Some(state)) = (
            names.name(stub.flow_type).cloned(),
            names.name(stub.state).cloned(),
        ) {
            self.catalog_remove_at(key, (&flow_type, &state, stub.updated_at));
        }
        self.expiries.remove(&(stub.removal, stub.sequence));
    }

    /// Removes a cold Flow at the end of its retention.
    pub(super) fn remove_cold(&mut self, key: &Parts) {
        if let Some((stored, Slot::Cold(stub))) = self.records.remove_entry(key) {
            self.unindex_stub(&stored, &stub);
            self.forget(&stub);
        }
    }

    /// A stub with its type and state names numbered; none once every
    /// number is taken.
    pub(super) fn stub(
        &mut self,
        location: Location,
        (flow_type, state): (&[u8], &[u8]),
        (updated_at, sequence, priority, removal): (u64, u64, u8, u64),
        (history, values): (u64, u64),
    ) -> Option<Stub> {
        Some(Stub {
            file: location.file,
            offset: location.offset,
            length: location.length,
            flow_type: self.cold.names.id(flow_type)?,
            state: self.cold.names.id(state)?,
            updated_at,
            sequence,
            priority,
            removal,
            history: u32::try_from(history).unwrap_or(u32::MAX),
            values: u32::try_from(values).unwrap_or(u32::MAX),
            listed: false,
        })
    }

    pub(super) fn cold_store(&self) -> &ColdStore {
        &self.cold.store
    }

    /// The cold files this shard's stubs name.
    pub(crate) fn cold_files(&self) -> HashSet<u64> {
        self.records.stubs().map(|(_, stub)| stub.file).collect()
    }
}
