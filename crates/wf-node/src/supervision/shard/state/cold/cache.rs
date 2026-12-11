//! Bounded per-shard cold-Flow read cache keyed by immutable [`Location`]
//! (ADR-016).
//!
//! Cold files are strictly append-only, so a `(file, offset, length)` key can
//! never become stale across rewinds, retries, expirations, or re-demotions.
//! Caching decoded [`Entry`] values behind `Arc` turns repeated cold
//! `FLOW.GET`, `FLOW.HISTORY`, and `FLOW.VALUE.MGET` reads into O(1) memory
//! hits without any invalidation hooks.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use wf_application::commands::flow::record::Include;
use wf_application::commands::flow::term::Term;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_storage::cold::Location;

use super::super::key::KeyLookup;
use super::super::records::Placed;
use super::super::{Entry, Key, ShardState};
use super::{Seen, Stub, image_parts};

/// Per-shard decoded cold-entry budget (4 MiB).
const BUDGET_BYTES: usize = 4 * 1024 * 1024;
/// Largest single cold image eligible for caching (256 KiB).
const MAX_ENTRY_BYTES: usize = 256 * 1024;
/// Approximate heap overhead of a decoded [`Entry`] beyond raw image bytes.
const FIXED_OVERHEAD_BYTES: usize = 512;

/// Bounded FIFO cache of decoded cold Flows keyed by immutable [`Location`].
pub(in crate::supervision::shard::state) struct ColdCache {
    entries: HashMap<Location, (Arc<Entry>, usize)>,
    order: VecDeque<Location>,
    used: usize,
    budget: usize,
}

impl Default for ColdCache {
    fn default() -> Self {
        Self::new(BUDGET_BYTES)
    }
}

impl ColdCache {
    pub(in crate::supervision::shard::state) fn new(budget: usize) -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            used: 0,
            budget,
        }
    }

    pub(in crate::supervision::shard::state) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(in crate::supervision::shard::state) fn get(&self, loc: &Location) -> Option<Arc<Entry>> {
        self.entries.get(loc).map(|(entry, _)| Arc::clone(entry))
    }

    pub(in crate::supervision::shard::state) fn insert(
        &mut self,
        loc: Location,
        entry: Arc<Entry>,
        image_bytes: usize,
    ) {
        if self.budget == 0 || image_bytes > MAX_ENTRY_BYTES || self.entries.contains_key(&loc) {
            return;
        }
        let weight = image_bytes.saturating_add(FIXED_OVERHEAD_BYTES);
        if weight > self.budget {
            return;
        }
        while self.used.saturating_add(weight) > self.budget {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if let Some((_, evicted_weight)) = self.entries.remove(&oldest) {
                self.used = self.used.saturating_sub(evicted_weight);
            }
        }
        self.entries.insert(loc, (entry, weight));
        self.order.push_back(loc);
        self.used = self.used.saturating_add(weight);
    }
}

/// Decodes a cold image into an [`Entry`] using the shard's interned ids.
pub(super) fn decode_entry(
    bytes: &[u8],
    sequence: u64,
    (type_id, state_id, part_id): (u32, u32, u32),
) -> Option<Entry> {
    let (restored, history) = image_parts(bytes)?;
    Some(Entry {
        record: restored.record,
        priority: restored.priority,
        type_id,
        state_id,
        part_id,
        sequence,
        meta: restored.meta.map(Box::new),
        history,
    })
}

fn unreadable(why: &dyn std::fmt::Display) -> ServiceError {
    tracing::warn!("a Flow on disk could not be read: {why}");
    ServiceError::Unavailable
}

impl ShardState {
    /// Loads a cold Flow into `Arc<Entry>`, hitting the shard-local
    /// [`ColdCache`] first and using the shard-local [`ColdReader`] on misses.
    pub(in crate::supervision::shard::state) fn load_arc(
        &self,
        partition: &Partition,
        stub: &Stub,
    ) -> Result<Arc<Entry>, ServiceError> {
        let loc = stub.location();
        if let Some(entry) = self.cold.cache.borrow().get(&loc) {
            return Ok(entry);
        }
        let part_id = self.partitions.lookup(partition).unwrap_or(u32::MAX);
        let decoded = self
            .cold
            .reader
            .borrow_mut()
            .read_with(loc, |bytes| {
                decode_entry(bytes, stub.sequence, (stub.flow_type, stub.state, part_id))
            })
            .map_err(|error| unreadable(&error))?
            .ok_or_else(|| unreadable(&"its image did not decode"))?;
        let arc = Arc::new(decoded);
        let image_len = usize::try_from(loc.length).unwrap_or(usize::MAX);
        self.cold
            .cache
            .borrow_mut()
            .insert(loc, Arc::clone(&arc), image_len);
        Ok(arc)
    }

    /// Looks up `key`, hitting [`ColdCache`] for cold Flows and propagating
    /// [`ServiceError::Unavailable`] when a cold image cannot be read.
    pub(in crate::supervision::shard::state) fn load_seen_kv<Q: KeyLookup>(
        &self,
        key: &Q,
    ) -> Result<Option<(&Key, Seen<'_>)>, ServiceError> {
        let Some((stored, slot)) = self.records.get_key_value(key) else {
            return Ok(None);
        };
        let seen = match slot {
            Placed::Hot(entry) | Placed::Warm(entry, _) => Seen::Here(entry),
            Placed::Cold(stub) => Seen::Cached(self.load_arc(&stored.0, stub)?),
        };
        Ok(Some((stored, seen)))
    }

    /// The reply map of the Flow under `key`, if stored.
    pub(in crate::supervision::shard::state) fn record_term<Q: KeyLookup>(
        &self,
        key: &Q,
        include: &Include,
    ) -> Option<Term> {
        let defaults = self.defaults();
        let (key, entry) = self.seen_kv(key)?;
        Some(self.view(key, &entry, &defaults).term(include))
    }
}
