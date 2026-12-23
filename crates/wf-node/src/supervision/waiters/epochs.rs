//! Per-shard, per-`flow_type` cache-line-aligned arrival epochs and parked
//! counts (ADR-013).
//!
//! Each shard owns its own 64-byte-aligned row of [`EPOCH_BUCKETS`] arrival
//! epochs so concurrent shard write rounds never contend on a shared `SeqCst`
//! cache line. Dekker's `SeqCst` protocol holds because shards increment their
//! own row (`SeqCst`) then load the bucket's `parked` count (`SeqCst`), while
//! parking increments `parked` (`SeqCst`) then sums every shard's row
//! (`SeqCst`).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;

use super::mixed::Mixed;

/// Number of independent arrival-epoch buckets (must be a power of two <= 128).
pub(super) const EPOCH_BUCKETS: usize = 128;
const BUCKET_MASK: u64 = 0x7f;

/// One shard's private array of bucket epochs, aligned to a cache line so
/// neighboring shards never false-share writes.
#[repr(align(64))]
struct ShardEpochs {
    epochs: [AtomicU64; EPOCH_BUCKETS],
}

impl ShardEpochs {
    fn new() -> Self {
        Self {
            epochs: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }
}

/// One cache-line-padded parked count per bucket (read-only across shards when
/// zero waiters are parked in that bucket), and what those claims may take.
#[derive(Default)]
#[repr(align(64))]
struct ParkedBucket {
    parked: AtomicUsize,
    mixed: Mixed,
}

/// Bitset of buckets in `0..EPOCH_BUCKETS`, stored inline with zero heap
/// allocations.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct BucketMask([u64; 2]);

impl BucketMask {
    /// Marks `bucket` as present in the mask.
    pub(crate) fn insert(&mut self, bucket: usize) {
        let word = bucket.wrapping_shr(6);
        let bit = u32::try_from(bucket & 63).unwrap_or(0);
        if let Some(slot) = self.0.get_mut(word) {
            *slot |= 1_u64.wrapping_shl(bit);
        }
    }

    /// Whether `bucket` is set in the mask.
    pub(crate) fn contains(self, bucket: usize) -> bool {
        let word = bucket.wrapping_shr(6);
        let bit = u32::try_from(bucket & 63).unwrap_or(0);
        self.0
            .get(word)
            .is_some_and(|&slot| (slot & 1_u64.wrapping_shl(bit)) != 0)
    }

    /// Whether no bucket is set.
    pub(crate) const fn is_empty(self) -> bool {
        let [lo, hi] = self.0;
        lo == 0 && hi == 0
    }

    /// Unions `other` into this mask.
    pub(crate) const fn merge(&mut self, other: Self) {
        self.0[0] |= other.0[0];
        self.0[1] |= other.0[1];
    }

    /// Iterates every set bucket index in ascending order.
    pub(super) fn iter(self) -> impl Iterator<Item = usize> {
        let mut words = self.0;
        let mut word_index = 0_usize;
        std::iter::from_fn(move || next_bucket(&mut words, &mut word_index))
    }
}

fn next_bucket(words: &mut [u64; 2], word_index: &mut usize) -> Option<usize> {
    while let Some(word) = words.get_mut(*word_index) {
        if *word == 0 {
            *word_index = word_index.saturating_add(1);
            continue;
        }
        let bit = usize::try_from(word.trailing_zeros()).unwrap_or(0);
        *word &= word.wrapping_sub(1);
        return Some(word_index.wrapping_shl(6) | bit);
    }
    None
}

/// Shared sharded epoch table and per-bucket parked counts.
#[derive(Clone)]
pub(super) struct EpochTable {
    shards: Arc<[ShardEpochs]>,
    parked: Arc<[ParkedBucket]>,
    /// What [`Mixed`] counts its milliseconds from.
    opened: Instant,
}

/// Deterministic 64-bit FNV-1a + `SplitMix64` hash for a `flow_type` name,
/// shared by waiter epoch buckets and 256-bit `ShardSummary` presence masks.
#[inline]
pub(crate) fn hash_flow_type(flow_type: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for &byte in flow_type {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash ^= hash.wrapping_shr(30);
    hash = hash.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    hash ^= hash.wrapping_shr(27);
    hash = hash.wrapping_mul(0x94d0_49bb_1331_11eb);
    hash ^ hash.wrapping_shr(31)
}

impl EpochTable {
    #[cfg(test)]
    pub(super) fn new() -> Self {
        Self::with_shards(1)
    }

    pub(super) fn with_shards(shard_count: usize) -> Self {
        let count = shard_count.max(1);
        let shards: Vec<ShardEpochs> = (0..count).map(|_| ShardEpochs::new()).collect();
        let parked: Vec<ParkedBucket> = (0..EPOCH_BUCKETS)
            .map(|_| ParkedBucket::default())
            .collect();
        Self {
            shards: Arc::from(shards),
            parked: Arc::from(parked),
            opened: Instant::now(),
        }
    }

    /// Deterministic bucket index in `0..EPOCH_BUCKETS` for `flow_type`
    /// (64-bit FNV-1a with a `SplitMix64` finalizer).
    pub(super) fn bucket_index(flow_type: &[u8]) -> usize {
        usize::try_from(hash_flow_type(flow_type) & BUCKET_MASK).unwrap_or(0)
    }

    fn sum_bucket(&self, bucket: usize) -> u64 {
        let mut total = 0_u64;
        for row in self.shards.iter() {
            if let Some(epoch) = row.epochs.get(bucket) {
                total = total.wrapping_add(epoch.load(Ordering::SeqCst));
            }
        }
        total
    }

    /// Loads `flow_type`'s arrival epoch (`SeqCst`) before a claim attempt.
    pub(super) fn epoch_for(&self, flow_type: &[u8]) -> u64 {
        let bucket = Self::bucket_index(flow_type);
        self.sum_bucket(bucket)
    }

    fn ms(&self, now: Instant) -> u64 {
        let passed = now.saturating_duration_since(self.opened).as_millis();
        u64::try_from(passed).unwrap_or(u64::MAX)
    }

    /// Dekker park step: increments `bucket`'s parked count (`SeqCst`), then
    /// loads its summed epoch across all shards (`SeqCst`). The claim may take
    /// the Flows `takes` names.
    pub(super) fn park_enter(&self, bucket: usize, takes: u64, now: Instant) -> u64 {
        let Some(slot) = self.parked.get(bucket) else {
            return 0;
        };
        let first = slot.parked.fetch_add(1, Ordering::SeqCst) == 0;
        slot.mixed.parks(takes, first, self.ms(now));
        self.sum_bucket(bucket)
    }

    /// Decrements `bucket`'s parked count (`SeqCst`) when a waiter leaves.
    pub(super) fn park_leave(&self, bucket: usize, takes: u64, now: Instant) {
        if let Some(slot) = self.parked.get(bucket) {
            slot.mixed.leaves(takes, self.ms(now));
            slot.parked.fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// Whether the claims of `flow_type` that wait or did a while ago may take
    /// different Flows.
    pub(super) fn mixed(&self, flow_type: &[u8], now: Instant) -> bool {
        self.parked
            .get(Self::bucket_index(flow_type))
            .is_some_and(|slot| slot.mixed.is(self.ms(now)))
    }

    /// Whether a claim is parked in `flow_type`'s bucket.
    pub(super) fn has_parked(&self, flow_type: &[u8]) -> bool {
        self.parked
            .get(Self::bucket_index(flow_type))
            .is_some_and(|slot| slot.parked.load(Ordering::SeqCst) > 0)
    }

    /// Dekker arrival step on `shard`: bumps `shard`'s private row for each
    /// touched bucket (`SeqCst`) and returns the subset with parked waiters.
    pub(super) fn bump_and_parked(&self, shard: usize, touched: BucketMask) -> BucketMask {
        let mut parked = BucketMask::default();
        let row_index = shard.checked_rem(self.shards.len()).unwrap_or(0);
        let Some(row) = self.shards.get(row_index) else {
            return parked;
        };
        for bucket in touched.iter() {
            let (Some(epoch), Some(slot)) = (row.epochs.get(bucket), self.parked.get(bucket))
            else {
                continue;
            };
            epoch.fetch_add(1, Ordering::SeqCst);
            if slot.parked.load(Ordering::SeqCst) > 0 {
                parked.insert(bucket);
            }
        }
        parked
    }
}
