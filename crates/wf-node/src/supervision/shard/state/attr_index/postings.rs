//! Posting map insertion, interned-key reuse, immediate empty-bucket pruning,
//! and compaction helpers for [`super::AttrIndex`].

use std::sync::Arc;

use super::super::Key;
use super::super::catalog::Members;
use super::{AttrIndex, PostingBucket, ValueBuckets};

fn add_value_buckets<'a>(
    by_val: &mut ValueBuckets,
    pair: (u32, u32),
    values: impl Iterator<Item = &'a Arc<[u8]>>,
) {
    for value in values {
        let buckets = by_val.entry(Arc::clone(value)).or_default();
        if !buckets.contains(&pair) {
            buckets.push(pair);
        }
    }
}

impl AttrIndex {
    fn record_value_bucket(&mut self, key: (u32, u32), value: Arc<[u8]>, pair: (u32, u32)) {
        let buckets = self
            .by_value
            .entry(key)
            .or_default()
            .entry(value)
            .or_default();
        if !buckets.contains(&pair) {
            buckets.push(pair);
        }
    }

    pub(super) fn add_posting_arc(
        &mut self,
        bucket: PostingBucket,
        value: Arc<[u8]>,
        slot: (u64, u64),
        key: Key,
    ) {
        let values = self.postings.entry(bucket).or_default();
        if let Some(members) = values.get_mut(value.as_ref()) {
            let was_empty = members.is_empty();
            members.insert(slot, key);
            if was_empty {
                self.record_value_bucket((bucket.0, bucket.3), value, (bucket.1, bucket.2));
            }
            return;
        }
        let mut members = Members::default();
        members.insert(slot, key);
        values.insert(Arc::clone(&value), members);
        self.record_value_bucket((bucket.0, bucket.3), value, (bucket.1, bucket.2));
    }

    /// Inserts `(slot, key)` under `(bucket, val_slice)`, reusing an existing
    /// interned `Arc<[u8]>` key whenever the value already exists.
    pub(super) fn add_posting_slice(
        &mut self,
        bucket: PostingBucket,
        val_slice: &[u8],
        slot: (u64, u64),
        key: Key,
    ) -> Arc<[u8]> {
        let (type_id, state_id, part_id, attr_id) = bucket;
        if let Some(values) = self.postings.get_mut(&bucket)
            && let Some(existing) = values.get_key_value(val_slice).map(|(k, _)| Arc::clone(k))
        {
            let became_non_empty = values.get_mut(existing.as_ref()).is_some_and(|members| {
                let was_empty = members.is_empty();
                members.insert(slot, key);
                was_empty
            });
            if became_non_empty {
                self.record_value_bucket(
                    (type_id, attr_id),
                    Arc::clone(&existing),
                    (state_id, part_id),
                );
            }
            return existing;
        }
        let arc = self
            .by_value
            .get(&(type_id, attr_id))
            .and_then(|vals| vals.get_key_value(val_slice))
            .map_or_else(|| Arc::<[u8]>::from(val_slice), |(k, _)| Arc::clone(k));
        self.add_posting_arc(bucket, Arc::clone(&arc), slot, key);
        arc
    }

    pub(super) fn remove_posting(
        &mut self,
        bucket: PostingBucket,
        value: &[u8],
        slot: &(u64, u64),
    ) {
        let mut became_empty = false;
        let mut drop_bucket = false;
        if let Some(values) = self.postings.get_mut(&bucket) {
            if let Some(members) = values.get_mut(value) {
                members.remove(slot);
                became_empty = members.is_empty();
            }
            if became_empty {
                values.remove(value);
                drop_bucket = values.is_empty();
            }
        }
        if drop_bucket {
            self.postings.remove(&bucket);
        }
        if !became_empty {
            return;
        }
        self.prune_value_bucket((bucket.0, bucket.3), value, (bucket.1, bucket.2));
    }

    fn prune_value_bucket(&mut self, key: (u32, u32), value: &[u8], pair: (u32, u32)) {
        let Some(by_val) = self.by_value.get_mut(&key) else {
            return;
        };
        let drop_val = by_val.get_mut(value).is_some_and(|pairs| {
            if let Some(pos) = pairs.iter().position(|p| *p == pair) {
                pairs.swap_remove(pos);
            }
            pairs.is_empty()
        });
        if drop_val {
            by_val.remove(value);
        }
        if by_val.is_empty() {
            self.by_value.remove(&key);
        }
    }

    pub(in super::super) fn prune_empty(&mut self) {
        if self.postings.is_empty() {
            return;
        }
        for values in self.postings.values_mut() {
            values.retain(|_, members| !members.is_empty());
        }
        self.postings.retain(|_, values| !values.is_empty());
        self.by_value.clear();
        for (&(type_id, state_id, part_id, attr_id), values) in &self.postings {
            let by_val = self.by_value.entry((type_id, attr_id)).or_default();
            add_value_buckets(by_val, (state_id, part_id), values.keys());
        }
    }

    pub(in super::super) fn pack(&mut self) {
        for values in self.postings.values_mut() {
            for members in values.values_mut() {
                members.pack();
            }
        }
    }
}
