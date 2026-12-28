//! Bounded per-shard cold-Flow read cache keyed by immutable [`Location`]
//! with CLOCK (second-chance) eviction and optional pre-encoded `FLOW.GET`
//! wire-byte caching (ADR-016, Wave 10C).
//!
//! Cold files are strictly append-only, so a `(file, offset, length)` key can
//! never become stale across rewinds, retries, expirations, or re-demotions.
//! Caching decoded [`Entry`] values behind `Arc` (and pre-encoded typed-map
//! bytes tagged by `policy_epoch` and `include_payload`) turns repeated cold
//! `FLOW.GET`, `FLOW.HISTORY`, and `FLOW.VALUE.MGET` reads into O(1) memory
//! hits with zero allocations on repeated `FLOW.GET`s.

use std::cell::Cell;
use std::collections::VecDeque;
use std::sync::Arc;

use wf_application::commands::flow::record::Include;
use wf_application::commands::flow::term::Term;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_storage::cold::Location;

use super::super::key::{KeyLookup, Map};
use super::super::records::Placed;
use super::super::{Entry, Key, ShardState};
use super::form::image_parts;
use super::{Seen, Stub};

/// Per-shard decoded cold-entry budget (4 MiB).
const BUDGET_BYTES: usize = 4 * 1024 * 1024;
/// Largest single cold image eligible for caching (256 KiB).
const MAX_ENTRY_BYTES: usize = 256 * 1024;
/// Approximate heap overhead of a decoded [`Entry`] beyond raw image bytes.
const FIXED_OVERHEAD_BYTES: usize = 512;

struct CacheEntry {
    entry: Arc<Entry>,
    weight: usize,
    referenced: Cell<bool>,
    /// Pre-encoded FSNP typed-map `FLOW.GET` bytes keyed by
    /// `(policy_epoch, include_payload)`.
    encoded: Option<(u64, bool, Arc<[u8]>)>,
}

/// Bounded CLOCK (second-chance) cache of decoded cold Flows keyed by immutable
/// [`Location`].
pub(in crate::supervision::shard::state) struct ColdCache {
    entries: Map<Location, CacheEntry>,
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
            entries: Map::default(),
            order: VecDeque::new(),
            used: 0,
            budget,
        }
    }

    pub(in crate::supervision::shard::state) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(in crate::supervision::shard::state) fn get(&self, loc: &Location) -> Option<Arc<Entry>> {
        let item = self.entries.get(loc)?;
        item.referenced.set(true);
        Some(Arc::clone(&item.entry))
    }

    /// Returns cached pre-encoded `FLOW.GET` typed-map wire bytes when
    /// `(policy_epoch, include_payload)` matches, marking the slot referenced.
    pub(in crate::supervision::shard::state) fn get_encoded(
        &self,
        loc: &Location,
        policy_epoch: u64,
        include_payload: bool,
    ) -> Option<Arc<[u8]>> {
        let item = self.entries.get(loc)?;
        item.referenced.set(true);
        let (epoch, payload, bytes) = item.encoded.as_ref()?;
        (*epoch == policy_epoch && *payload == include_payload).then(|| Arc::clone(bytes))
    }

    /// Attaches pre-encoded `FLOW.GET` wire bytes to an already-cached cold
    /// entry, adjusting its tracked weight and evicting if needed.
    pub(in crate::supervision::shard::state) fn put_encoded(
        &mut self,
        loc: Location,
        policy_epoch: u64,
        include_payload: bool,
        bytes: Arc<[u8]>,
    ) {
        if self.budget == 0 || bytes.len() > MAX_ENTRY_BYTES {
            return;
        }
        let Some(item) = self.entries.get_mut(&loc) else {
            return;
        };
        let old_len = item.encoded.as_ref().map_or(0, |(_, _, prev)| prev.len());
        let new_len = bytes.len();
        item.encoded = Some((policy_epoch, include_payload, bytes));
        item.referenced.set(true);
        if new_len >= old_len {
            let delta = new_len.saturating_sub(old_len);
            item.weight = item.weight.saturating_add(delta);
            self.used = self.used.saturating_add(delta);
            self.evict_until(self.budget, Some(loc));
        } else {
            let delta = old_len.saturating_sub(new_len);
            item.weight = item.weight.saturating_sub(delta);
            self.used = self.used.saturating_sub(delta);
        }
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
        self.evict_until(self.budget.saturating_sub(weight), None);
        self.entries.insert(
            loc,
            CacheEntry {
                entry,
                weight,
                referenced: Cell::new(false),
                encoded: None,
            },
        );
        self.order.push_back(loc);
        self.used = self.used.saturating_add(weight);
    }

    fn evict_until(&mut self, target: usize, keep: Option<Location>) {
        // Bounded to 2 full sweeps of `order` so second-chance eviction always
        // terminates in O(evicted) amortized time.
        let mut spins = self.order.len().saturating_mul(2).saturating_add(1);
        while self.used > target && spins > 0 {
            spins = spins.saturating_sub(1);
            let Some(cand) = self.order.pop_front() else {
                break;
            };
            if keep == Some(cand) {
                self.order.push_back(cand);
                continue;
            }
            if let Some(item) = self.entries.get(&cand)
                && item.referenced.replace(false)
            {
                self.order.push_back(cand);
                continue;
            }
            if let Some(removed) = self.entries.remove(&cand) {
                self.used = self.used.saturating_sub(removed.weight);
            }
        }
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
            Placed::Hot(entry) | Placed::Warm(entry) => Seen::Here(entry),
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use wf_domain::history::EventKind;
    use wf_domain::workflow::admission::{AdmissionLimits, MAX_INLINE_BYTES};
    use wf_domain::workflow::restoration::{WorkflowRecordData, restore_record};
    use wf_storage::cold::Location;
    use wf_types::identity::RecordId;
    use wf_types::version::{Fence, TimestampMillis};

    use super::{ColdCache, FIXED_OVERHEAD_BYTES};
    use crate::supervision::shard::state::Entry;
    use crate::supervision::shard::state::events::History;

    fn dummy_entry(id: &[u8]) -> Result<Arc<Entry>, String> {
        let limits =
            AdmissionLimits::new(MAX_INLINE_BYTES, usize::MAX, 1).map_err(|e| e.to_string())?;
        let record = restore_record(
            WorkflowRecordData {
                id: RecordId::new(id.to_vec()).map_err(|e| e.to_string())?,
                workflow_type: b"orders".to_vec(),
                state: b"completed".to_vec(),
                version: 2,
                fence: Fence::new(1),
                attempts: 1,
                created_at: TimestampMillis::new(100),
                updated_at: TimestampMillis::new(200),
                next_run_at: None,
                run_state: None,
                lease: None,
                payload: None,
                result: None,
                error: None,
                latest_kind: EventKind::Completed,
                latest_version: 2,
                latest_fence: Fence::new(1),
            },
            limits,
        )
        .map_err(|e| e.to_string())?;
        Ok(Arc::new(Entry {
            record,
            priority: 0,
            type_id: 0,
            state_id: 0,
            part_id: 0,
            sequence: 1,
            meta: None,
            history: History::default(),
        }))
    }

    fn loc(offset: u64) -> Location {
        Location {
            file: 1,
            offset,
            length: 512,
        }
    }

    #[test]
    fn clock_eviction_keeps_referenced_hot_entries_over_cold_ones() -> Result<(), String> {
        let slot_weight = 512 + FIXED_OVERHEAD_BYTES;
        let mut cache = ColdCache::new(slot_weight * 2);
        let a = loc(0);
        let b = loc(512);
        let c = loc(1024);

        cache.insert(a, dummy_entry(b"a")?, 512);
        cache.insert(b, dummy_entry(b"b")?, 512);
        // Touch `a` so CLOCK gives it a second chance and evicts `b` first.
        assert!(cache.get(&a).is_some());
        cache.insert(c, dummy_entry(b"c")?, 512);

        assert!(cache.get(&a).is_some(), "hot entry survived CLOCK sweep");
        assert!(cache.get(&b).is_none(), "unreferenced entry evicted");
        assert!(cache.get(&c).is_some(), "new entry inserted");
        Ok(())
    }

    #[test]
    fn encoded_wire_cache_respects_policy_epoch_and_payload_flag() -> Result<(), String> {
        let mut cache = ColdCache::new(16 * 1024);
        let l = loc(0);
        cache.insert(l, dummy_entry(b"f1")?, 512);
        let wire: Arc<[u8]> = Arc::from(b"wire-v1".as_slice());
        cache.put_encoded(l, 1, false, Arc::clone(&wire));

        assert_eq!(cache.get_encoded(&l, 1, false), Some(wire));
        assert_eq!(cache.get_encoded(&l, 1, true), None);
        assert_eq!(cache.get_encoded(&l, 2, false), None);

        let updated: Arc<[u8]> = Arc::from(b"wire-v2-longer".as_slice());
        cache.put_encoded(l, 2, false, Arc::clone(&updated));
        assert_eq!(cache.get_encoded(&l, 2, false), Some(updated));
        Ok(())
    }
}
