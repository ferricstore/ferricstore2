//! Per-`flow_type` cache-line-aligned arrival epochs and parked counts
//! (ADR-013).
//!
//! Hashing each `flow_type` into one of [`EPOCH_BUCKETS`] independent
//! cache-line-padded slots keeps Dekker's `SeqCst` protocol scoped per bucket:
//! a busy queue creating Flows never invalidates an idle queue's epoch and
//! never wakes the waiter thread while its own bucket has zero parked claims.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// Number of independent arrival-epoch buckets (must be a power of two <= 128).
pub(super) const EPOCH_BUCKETS: usize = 128;
const BUCKET_MASK: u64 = 0x7f;

/// One cache-line-padded bucket pairing an arrival epoch with the count of
/// claims currently parked in this bucket (Dekker `SeqCst` pair).
#[repr(align(64))]
struct EpochBucket {
    epoch: AtomicU64,
    parked: AtomicUsize,
}

impl EpochBucket {
    const fn new() -> Self {
        Self {
            epoch: AtomicU64::new(0),
            parked: AtomicUsize::new(0),
        }
    }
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

/// Shared array of cache-line-padded epoch buckets.
#[derive(Clone)]
pub(super) struct EpochTable {
    buckets: Arc<[EpochBucket]>,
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
    pub(super) fn new() -> Self {
        let buckets: Vec<EpochBucket> = (0..EPOCH_BUCKETS).map(|_| EpochBucket::new()).collect();
        Self {
            buckets: Arc::from(buckets),
        }
    }

    /// Deterministic bucket index in `0..EPOCH_BUCKETS` for `flow_type`
    /// (64-bit FNV-1a with a `SplitMix64` finalizer).
    pub(super) fn bucket_index(flow_type: &[u8]) -> usize {
        usize::try_from(hash_flow_type(flow_type) & BUCKET_MASK).unwrap_or(0)
    }

    /// Loads `flow_type`'s arrival epoch (`SeqCst`) before a claim attempt.
    pub(super) fn epoch_for(&self, flow_type: &[u8]) -> u64 {
        let bucket = Self::bucket_index(flow_type);
        self.buckets
            .get(bucket)
            .map_or(0, |slot| slot.epoch.load(Ordering::SeqCst))
    }

    /// Dekker park step: increments `bucket`'s parked count (`SeqCst`), then
    /// loads its current epoch (`SeqCst`).
    pub(super) fn park_enter(&self, bucket: usize) -> u64 {
        let Some(slot) = self.buckets.get(bucket) else {
            return 0;
        };
        slot.parked.fetch_add(1, Ordering::SeqCst);
        slot.epoch.load(Ordering::SeqCst)
    }

    /// Decrements `bucket`'s parked count (`SeqCst`) when a waiter leaves.
    pub(super) fn park_leave(&self, bucket: usize) {
        if let Some(slot) = self.buckets.get(bucket) {
            slot.parked.fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// Dekker arrival step: bumps each touched bucket's epoch (`SeqCst`) and
    /// returns the subset of touched buckets with at least one parked waiter.
    pub(super) fn bump_and_parked(&self, touched: BucketMask) -> BucketMask {
        let mut parked = BucketMask::default();
        for bucket in touched.iter() {
            let Some(slot) = self.buckets.get(bucket) else {
                continue;
            };
            slot.epoch.fetch_add(1, Ordering::SeqCst);
            if slot.parked.load(Ordering::SeqCst) > 0 {
                parked.insert(bucket);
            }
        }
        parked
    }
}
