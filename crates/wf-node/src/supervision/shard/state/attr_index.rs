//! Opt-in inverted index over policy-indexed Flow attributes (`AttrIndex`).
//!
//! Only Flows carrying `meta.indexed_attributes` populate postings; Queue Flows
//! (`meta: None`) pay a single branch and zero allocations. Postings use the
//! same `(updated_at, sequence)` [`Members`] layout as [`Catalog`] so queries,
//! multi-attribute `AND`/`IN` plans, `COUNT` intersections, and `FLOW.STATS`
//! run over postings without reading cold files. Restored cold stubs of indexed
//! types rebuild incrementally after [`ShardState::go_live`].

mod count;
mod info;
mod plan;
mod postings;
mod query;
mod rebuild;
#[cfg(test)]
mod tests;

pub(super) use plan::QueryPlan;

use std::collections::HashSet;
use std::sync::Arc;

use wf_application::commands::flow::meta::Attributes;
use wf_application::commands::flow::term::Term;

use super::catalog::Members;
use super::{Entry, Key, Map};
use query::{encode_term_scalar, encode_term_scalar_stack};
use rebuild::RebuildQueue;

pub(super) type Set<T> = HashSet<T, foldhash::fast::RandomState>;
type PostingBucket = (u32, u32, u32, u32); // (type_id, state_id, part_id, attr_id)
type ValueBuckets = Map<Arc<[u8]>, Vec<(u32, u32)>>;

const MAX_UNINDEXED_TRACKED: usize = 1024;

struct EntryPosting {
    type_id: u32,
    state_id: u32,
    part_id: u32,
    attr_id: u32,
    value: Arc<[u8]>,
}

/// Shard-local opt-in inverted index for `policy.indexed_attributes`.
#[derive(Default)]
pub(super) struct AttrIndex {
    /// Interned names of attributes that have been indexed by a policy.
    attr_ids: Map<Box<str>, u32>,
    next_attr_id: u32,
    /// `(type_id, state_id, part_id, attr_id) -> (canonical_val -> Members)`.
    postings: Map<PostingBucket, Map<Arc<[u8]>, Members>>,
    /// `(type_id, attr_id) -> (canonical_val -> [(state_id, part_id)])` so
    /// any-state queries and `Scope::Auto` `FLOW.STATS` probe only live buckets.
    by_value: Map<(u32, u32), ValueBuckets>,
    /// Reverse index by Flow `sequence` for `O(indexed_attrs)` removal and
    /// in-place state moves (`direct/claim.rs`) without reading cold files.
    by_seq: Map<u64, Vec<EntryPosting>>,
    /// Per `type_id`, attribute names written on at least one Flow when that
    /// attribute was NOT in `meta.indexed_attributes`. Disqualifies `FLOW.QUERY`
    /// and single-state `FLOW.STATS` fast paths for `(type_id, attr)` so
    /// pre-policy Flows are never missed.
    unindexed_writes: Map<u32, Set<Box<str>>>,
    /// Types whose distinct unindexed attribute names exceeded
    /// [`MAX_UNINDEXED_TRACKED`], bounding memory even under random keys.
    unindexed_overflow: Set<u32>,
    /// Per-type restored-cold fallback set; entries are cleared once
    /// [`ShardState::step_attr_rebuild`] rebuilds all live stubs of that type
    /// cleanly from cold files.
    restored_cold_types: Set<u32>,
    /// Restored cold stubs awaiting incremental rebuild after
    /// [`ShardState::go_live`].
    rebuild: RebuildQueue,
    /// `(type_id, attr_id)` pairs that saw a `-0.0_f64` value; falls back on
    /// `FLOW.ATTRIBUTE_VALUES` so `inspect("-0.0")` stays distinct from `"0.0"`.
    neg_zero_attrs: Set<(u32, u32)>,
    /// Hard disable flag (used by differential reference tests).
    disabled: bool,
}

fn held_items(term: &Term) -> &[Term] {
    match term {
        Term::List(items) => items.as_slice(),
        other => std::slice::from_ref(other),
    }
}

impl AttrIndex {
    pub(super) const fn is_disabled(&self) -> bool {
        self.disabled
    }

    #[cfg(test)]
    pub(super) fn restored_cold(&self) -> bool {
        self.disabled || !self.restored_cold_types.is_empty()
    }

    #[cfg(test)]
    pub(super) fn mark_restored_cold(&mut self) {
        self.disabled = true;
    }

    pub(super) fn is_type_restored_cold(&self, type_id: u32) -> bool {
        self.disabled || self.restored_cold_types.contains(&type_id)
    }

    pub(super) fn record_restored_stub(&mut self, type_id: u32, sequence: u64, key: Key) {
        self.restored_cold_types.insert(type_id);
        if !self.disabled {
            self.rebuild.push(type_id, sequence, key);
        }
    }

    pub(super) const fn has_pending_rebuild(&self) -> bool {
        !self.rebuild.is_empty()
    }

    const fn rebuild_mut(&mut self) -> &mut RebuildQueue {
        &mut self.rebuild
    }

    pub(super) fn clear_restored_cold_type(&mut self, type_id: u32) {
        self.restored_cold_types.remove(&type_id);
    }

    pub(super) fn attr_id(&self, name: &str) -> Option<u32> {
        self.attr_ids.get(name).copied()
    }

    /// Whether every Flow of `type_id` holding `name` is guaranteed to be
    /// indexed here (no un-rebuilt cold stubs and no unindexed write of `name`).
    pub(super) fn is_complete(&self, type_id: u32, name: &str) -> bool {
        if self.is_type_restored_cold(type_id) || self.unindexed_overflow.contains(&type_id) {
            return false;
        }
        !self
            .unindexed_writes
            .get(&type_id)
            .is_some_and(|names| names.contains(name))
    }

    pub(super) fn get(&self, bucket: PostingBucket, value: &[u8]) -> Option<&Members> {
        self.postings.get(&bucket)?.get(value)
    }

    pub(super) fn bucket_values(&self, bucket: PostingBucket) -> Option<&Map<Arc<[u8]>, Members>> {
        self.postings.get(&bucket)
    }

    pub(super) fn attr_value_buckets(&self, type_id: u32, attr_id: u32) -> Option<&ValueBuckets> {
        self.by_value.get(&(type_id, attr_id))
    }

    pub(super) fn has_neg_zero(&self, type_id: u32, attr_id: u32) -> bool {
        self.neg_zero_attrs.contains(&(type_id, attr_id))
    }

    pub(super) fn value_buckets(&self, type_id: u32, attr_id: u32, value: &[u8]) -> &[(u32, u32)] {
        self.by_value
            .get(&(type_id, attr_id))
            .and_then(|values| values.get(value))
            .map_or(&[], Vec::as_slice)
    }

    fn intern_attr(&mut self, name: &str) -> Option<u32> {
        if let Some(&id) = self.attr_ids.get(name) {
            return Some(id);
        }
        let id = self.next_attr_id;
        self.next_attr_id = self.next_attr_id.checked_add(1)?;
        self.attr_ids.insert(name.into(), id);
        Some(id)
    }

    fn record_unindexed(&mut self, type_id: u32, name: &str) {
        if self.unindexed_overflow.contains(&type_id) {
            return;
        }
        let set = self.unindexed_writes.entry(type_id).or_default();
        if set.contains(name) {
            return;
        }
        if set.len() >= MAX_UNINDEXED_TRACKED {
            set.clear();
            self.unindexed_overflow.insert(type_id);
            return;
        }
        set.insert(name.into());
    }

    /// Indexes policy-indexed attributes of `entry` and records any unindexed
    /// attribute names written on `entry.type_id`. Zero cost for `meta: None`.
    #[inline]
    pub(super) fn insert(&mut self, key: &Key, entry: &Entry) {
        let Some(meta) = entry.meta.as_deref() else {
            return;
        };
        if meta.attributes.is_empty() {
            return;
        }
        self.insert_attributes(
            key,
            (entry.type_id, entry.state_id, entry.part_id),
            (entry.record.updated_at().get(), entry.sequence),
            &meta.attributes,
            meta.indexed_attributes.as_slice(),
        );
    }

    fn index_scalar_slice(
        &mut self,
        bucket: PostingBucket,
        slot: (u64, u64),
        key: &Key,
        val_slice: &[u8],
        recorded: &mut Vec<EntryPosting>,
        start: usize,
    ) {
        if recorded
            .get(start..)
            .is_some_and(|prior| prior.iter().any(|p| p.value.as_ref() == val_slice))
        {
            return;
        }
        let arc = self.add_posting_slice(bucket, val_slice, slot, key.clone());
        recorded.push(EntryPosting {
            type_id: bucket.0,
            state_id: bucket.1,
            part_id: bucket.2,
            attr_id: bucket.3,
            value: arc,
        });
    }

    fn index_attribute(
        &mut self,
        bucket: PostingBucket,
        slot: (u64, u64),
        key: &Key,
        raw: &Term,
        recorded: &mut Vec<EntryPosting>,
    ) {
        let start = recorded.len();
        for item in held_items(raw) {
            if let Term::Float(val) = item
                && *val == 0.0
                && val.is_sign_negative()
            {
                self.neg_zero_attrs.insert((bucket.0, bucket.3));
            }
            if let Some(stack) = encode_term_scalar_stack(item) {
                self.index_scalar_slice(bucket, slot, key, stack.as_slice(), recorded, start);
            } else if let Some(heap) = encode_term_scalar(item) {
                self.index_scalar_slice(bucket, slot, key, &heap, recorded, start);
            }
        }
    }

    /// Indexes `attributes` stamped with `indexed` for a live entry or a
    /// restored cold stub.
    pub(super) fn insert_attributes(
        &mut self,
        key: &Key,
        (type_id, state_id, part_id): (u32, u32, u32),
        slot: (u64, u64),
        attributes: &Attributes,
        indexed: &[String],
    ) {
        if attributes.is_empty() {
            return;
        }
        for name in attributes.keys() {
            if !indexed.iter().any(|allowed| allowed == name) {
                self.record_unindexed(type_id, name);
            }
        }
        if indexed.is_empty() {
            return;
        }
        let mut recorded: Vec<EntryPosting> = Vec::new();
        for name in indexed {
            let Some(raw) = attributes.get(name) else {
                continue;
            };
            let Some(attr_id) = self.intern_attr(name) else {
                self.record_unindexed(type_id, name);
                continue;
            };
            let bucket = (type_id, state_id, part_id, attr_id);
            self.index_attribute(bucket, slot, key, raw, &mut recorded);
        }
        if !recorded.is_empty() {
            self.by_seq.insert(slot.1, recorded);
        }
    }

    /// Removes every posting of `sequence` at `updated_at`.
    #[inline]
    pub(super) fn remove(&mut self, sequence: u64, updated_at: u64) {
        if self.by_seq.is_empty() {
            return;
        }
        let Some(entries) = self.by_seq.remove(&sequence) else {
            return;
        };
        let slot = (updated_at, sequence);
        for posting in entries {
            let bucket = (
                posting.type_id,
                posting.state_id,
                posting.part_id,
                posting.attr_id,
            );
            self.remove_posting(bucket, posting.value.as_ref(), &slot);
        }
    }

    /// Moves an in-place claimed or reclaimed Flow's postings from
    /// `old_updated` to `(new_state_id, new_updated)`.
    #[inline]
    pub(super) fn move_entry(
        &mut self,
        sequence: u64,
        old_updated: u64,
        new_state_id: u32,
        new_updated: u64,
        key: &Key,
    ) {
        if self.by_seq.is_empty() {
            return;
        }
        let Some(mut entries) = self.by_seq.remove(&sequence) else {
            return;
        };
        let old_slot = (old_updated, sequence);
        let new_slot = (new_updated, sequence);
        for posting in &mut entries {
            let old_bucket = (
                posting.type_id,
                posting.state_id,
                posting.part_id,
                posting.attr_id,
            );
            self.remove_posting(old_bucket, posting.value.as_ref(), &old_slot);
            posting.state_id = new_state_id;
            let new_bucket = (
                posting.type_id,
                new_state_id,
                posting.part_id,
                posting.attr_id,
            );
            self.add_posting_arc(
                new_bucket,
                Arc::clone(&posting.value),
                new_slot,
                key.clone(),
            );
        }
        self.by_seq.insert(sequence, entries);
    }
}
