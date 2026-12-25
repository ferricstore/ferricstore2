//! Per-`flow_type` 256-bucket presence counters and incremental earliest
//! running lease deadline tracking.

use std::collections::BTreeSet;

use super::super::super::{ShardSummary, TYPE_BUCKETS, TypeMask};
use super::super::QueueKey;
use super::super::cold::names::{Names, STATE_RUNNING};

/// Sentinel value in `bucket_by_type` indicating an uncached `type_id`.
const UNSET_BUCKET: u16 = u16::MAX;

struct BucketCounters {
    ready: [[u64; TYPE_BUCKETS]; 3],
    leased: [u64; TYPE_BUCKETS],
}

impl Default for BucketCounters {
    fn default() -> Self {
        Self {
            ready: [[0; TYPE_BUCKETS]; 3],
            leased: [0; TYPE_BUCKETS],
        }
    }
}

/// Up to which lease end the looks at the leases that ended went (`lost.rs`). A
/// lease that ends before that, by a caller's clock, takes them back there.
#[derive(Default)]
pub(in super::super) struct Looked {
    /// To tell the claims that wait.
    pub(in super::super) told: u64,
    /// To give back places in limits.
    pub(in super::super) places: u64,
}

/// Per-`flow_type` 256-bucket due and leased counters with O(1)-maintained
/// summary presence bitmasks and O(1)-maintained earliest running lease head.
#[derive(Default)]
pub(in super::super) struct TypeBucketCounts {
    counts: Box<BucketCounters>,
    ready_masks: [TypeMask; 3],
    leased_mask: TypeMask,
    /// Cached bucket (`0..256`) per interned `type_id`, populated lazily from
    /// [`Names`] on first queue touch.
    bucket_by_type: Vec<u16>,
    /// Earliest lease deadline `(deadline, type_id, priority)` for each
    /// non-empty `STATE_RUNNING` queue, giving O(1) `earliest_lease()`.
    running_heads: BTreeSet<(u64, u32, u8)>,
    pub(in super::super) looked: Looked,
}

fn update_bucket_counter(counter: &mut u64, mask: &mut u64, bit: u64, added: bool) {
    if added {
        let prev = *counter;
        *counter = prev.saturating_add(1);
        if prev == 0 {
            *mask |= bit;
        }
    } else {
        let next = counter.saturating_sub(1);
        *counter = next;
        if next == 0 {
            *mask &= !bit;
        }
    }
}

impl TypeBucketCounts {
    pub(in super::super) const fn masks(&self) -> ([TypeMask; 3], TypeMask) {
        (self.ready_masks, self.leased_mask)
    }

    /// O(1) earliest lease deadline across every non-empty running queue, or
    /// `u64::MAX` when no Flow is leased.
    pub(in super::super) fn earliest_lease(&self) -> u64 {
        self.running_heads
            .first()
            .map_or(u64::MAX, |&(deadline, _, _)| deadline)
    }

    /// The type and priority of each queue of running Flows in which a lease
    /// ended by `now`.
    pub(in super::super) fn ended_leases(&self, now: u64) -> impl Iterator<Item = (u32, u8)> {
        self.running_heads
            .range(..=(now, u32::MAX, u8::MAX))
            .map(|&(_, type_id, priority)| (type_id, priority))
    }

    /// Notes a new lease end.
    pub(super) fn leased_until(&mut self, deadline: u64) {
        let before = deadline.saturating_sub(1);
        self.looked.told = self.looked.told.min(before);
        self.looked.places = self.looked.places.min(before);
    }

    pub(in super::super) fn update_running_head(
        &mut self,
        queue: QueueKey,
        prev_head: Option<u64>,
        next_head: Option<u64>,
    ) {
        if prev_head == next_head {
            return;
        }
        if let Some(old) = prev_head {
            let _ = self
                .running_heads
                .remove(&(old, queue.type_id, queue.priority));
        }
        if let Some(new) = next_head {
            let _ = self
                .running_heads
                .insert((new, queue.type_id, queue.priority));
        }
    }

    fn bucket_for_type(&mut self, names: &Names, type_id: u32) -> Option<usize> {
        let id = usize::try_from(type_id).ok()?;
        if let Some(&cached) = self.bucket_by_type.get(id)
            && usize::from(cached) < TYPE_BUCKETS
        {
            return Some(usize::from(cached));
        }
        let name = names.name(type_id)?;
        let bucket = ShardSummary::type_bucket(name);
        if self.bucket_by_type.len() <= id {
            self.bucket_by_type
                .resize(id.saturating_add(1), UNSET_BUCKET);
        }
        if let Some(slot) = self.bucket_by_type.get_mut(id) {
            *slot = u16::try_from(bucket).unwrap_or(0);
        }
        Some(bucket)
    }

    pub(in super::super) fn record(&mut self, names: &Names, queue: QueueKey, added: bool) {
        let Some(bucket) = self.bucket_for_type(names, queue.type_id) else {
            return;
        };
        let word = bucket.wrapping_shr(6);
        let shift = u32::try_from(bucket & 63).unwrap_or(0);
        let bit = 1_u64.wrapping_shl(shift);
        if queue.state_id == STATE_RUNNING {
            if let (Some(counter), Some(mask)) = (
                self.counts.leased.get_mut(bucket),
                self.leased_mask.get_mut(word),
            ) {
                update_bucket_counter(counter, mask, bit, added);
            }
            return;
        }
        let prio = usize::from(queue.priority.min(2));
        if let Some(counter) = self
            .counts
            .ready
            .get_mut(prio)
            .and_then(|row| row.get_mut(bucket))
            && let Some(mask) = self
                .ready_masks
                .get_mut(prio)
                .and_then(|words| words.get_mut(word))
        {
            update_bucket_counter(counter, mask, bit, added);
        }
    }

    #[cfg(test)]
    pub(super) fn verify(
        &self,
        expected_ready: &[[u64; TYPE_BUCKETS]; 3],
        expected_leased: &[u64; TYPE_BUCKETS],
        expected_ready_masks: &[TypeMask; 3],
        expected_leased_mask: TypeMask,
        expected_earliest: u64,
    ) -> Result<(), String> {
        if &self.counts.ready != expected_ready
            || &self.counts.leased != expected_leased
            || &self.ready_masks != expected_ready_masks
            || self.leased_mask != expected_leased_mask
            || self.earliest_lease() != expected_earliest
        {
            return Err(format!(
                "type bucket/lease mismatch: got {:?}/{:?} expiry={}, expected {:?}/{:?} expiry={}",
                self.ready_masks,
                self.leased_mask,
                self.earliest_lease(),
                expected_ready_masks,
                expected_leased_mask,
                expected_earliest,
            ));
        }
        Ok(())
    }
}
