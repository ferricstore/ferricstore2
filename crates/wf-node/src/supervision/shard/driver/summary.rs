//! Cache-line-aligned per-shard atomic summary counters and 256-bit
//! `flow_type` presence masks.

use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};

use super::super::super::waiters::hash_flow_type;
use super::super::state::ShardState;

/// Number of independent per-`flow_type` presence buckets in [`ShardSummary`].
pub(crate) const TYPE_BUCKETS: usize = 256;
/// Number of 64-bit words in a 256-bit presence mask.
pub(crate) const TYPE_WORDS: usize = TYPE_BUCKETS / 64;
/// One 256-bit presence bitmask (`4 × u64`).
pub(crate) type TypeMask = [u64; TYPE_WORDS];
/// A `(word_index, bit_mask)` pair addressing one bucket inside [`TypeMask`].
pub(crate) type TypeBit = (usize, u64);

/// Zero-sized 64-byte alignment barrier separating shard-published summary
/// fields from producer-mutated `backlog` across cache lines.
#[repr(align(64))]
struct CachePad;

/// 32-byte aligned slice of 64 `flow_type` buckets across all 3 ready
/// priorities plus leased Flows, so probing one `flow_type` always hits a
/// single cache line.
#[repr(C)]
pub(crate) struct TypeWord {
    pub(crate) ready_p0: AtomicU64,
    pub(crate) ready_p1: AtomicU64,
    pub(crate) ready_p2: AtomicU64,
    pub(crate) leased: AtomicU64,
}

impl TypeWord {
    const fn new(p0: u64, p1: u64, p2: u64, leased: u64) -> Self {
        Self {
            ready_p0: AtomicU64::new(p0),
            ready_p1: AtomicU64::new(p1),
            ready_p2: AtomicU64::new(p2),
            leased: AtomicU64::new(leased),
        }
    }
}

/// Cache-line-aligned per-shard atomic counters: shard-written summary fields
/// sit in lines 0..=2 (`0..160`); Tokio-mutated `backlog` sits behind
/// `CachePad` on its own isolated cache line (`192..256`).
#[repr(C, align(64))]
pub(crate) struct ShardSummary {
    /// Due-indexed Flows, published after each round.
    pub(crate) ready: AtomicU64,
    /// Leased running Flows, published after each round.
    pub(crate) leased: AtomicU64,
    /// The earliest lease deadline, `u64::MAX` with none.
    pub(crate) expiry: AtomicU64,
    /// Bitmask of priorities 0..=2 with nonzero due-indexed Flows (audit G25).
    pub(crate) priority_mask: AtomicU8,
    /// 256-bucket `flow_type` presence masks interleaved per 64-bucket word.
    pub(crate) words: [TypeWord; TYPE_WORDS],
    _pad_backlog: CachePad,
    /// Items sent and not yet taken by the shard (ADR-017).
    pub(crate) backlog: AtomicUsize,
}

impl ShardSummary {
    pub(crate) fn new(
        ready: u64,
        leased: u64,
        expiry: u64,
        by_priority: [u64; 3],
        (ready_buckets, leased_buckets): ([TypeMask; 3], TypeMask),
    ) -> Self {
        let [p0, p1, p2] = ready_buckets;
        let words = std::array::from_fn(|word| {
            TypeWord::new(
                p0.get(word).copied().unwrap_or(0),
                p1.get(word).copied().unwrap_or(0),
                p2.get(word).copied().unwrap_or(0),
                leased_buckets.get(word).copied().unwrap_or(0),
            )
        });
        Self {
            ready: AtomicU64::new(ready),
            leased: AtomicU64::new(leased),
            expiry: AtomicU64::new(expiry),
            priority_mask: AtomicU8::new(priority_mask_of(by_priority)),
            words,
            _pad_backlog: CachePad,
            backlog: AtomicUsize::new(0),
        }
    }

    /// Bucket index in `0..256` for `flow_type` in the per-type presence masks.
    #[inline]
    pub(crate) fn type_bucket(flow_type: &[u8]) -> usize {
        usize::try_from(hash_flow_type(flow_type) & 0xff).unwrap_or(0)
    }

    /// `(word, bit)` pair addressing `flow_type` in the 256-bit presence masks.
    #[inline]
    pub(crate) fn type_bit(flow_type: &[u8]) -> TypeBit {
        let bucket = Self::type_bucket(flow_type);
        let word = bucket.wrapping_shr(6);
        let shift = u32::try_from(bucket & 63).unwrap_or(0);
        (word, 1_u64.wrapping_shl(shift))
    }

    /// Whether this shard's last round held a due-indexed Flow in `bit`'s
    /// bucket (scoped to `priority` when set).
    #[inline]
    pub(crate) fn has_ready_bucket(&self, (word, bit): TypeBit, priority: Option<u8>) -> bool {
        let Some(slice) = self.words.get(word) else {
            return false;
        };
        let mask = match priority {
            Some(0) => slice.ready_p0.load(Ordering::Relaxed),
            Some(1) => slice.ready_p1.load(Ordering::Relaxed),
            Some(_) => slice.ready_p2.load(Ordering::Relaxed),
            None => {
                slice.ready_p0.load(Ordering::Relaxed)
                    | slice.ready_p1.load(Ordering::Relaxed)
                    | slice.ready_p2.load(Ordering::Relaxed)
            }
        };
        (mask & bit) != 0
    }

    /// Whether this shard's last round held a leased running Flow in `bit`'s
    /// bucket.
    #[inline]
    pub(crate) fn has_leased_bucket(&self, (word, bit): TypeBit) -> bool {
        self.words
            .get(word)
            .is_some_and(|slice| (slice.leased.load(Ordering::Relaxed) & bit) != 0)
    }

    /// 3-bit priority mask (`bit p` for priority `p`) of due-indexed Flows in
    /// `bit`'s bucket as of this shard's last round.
    #[inline]
    pub(crate) fn ready_priority_mask_for(&self, (word, bit): TypeBit) -> u8 {
        let Some(slice) = self.words.get(word) else {
            return 0;
        };
        let b0 = u8::from((slice.ready_p0.load(Ordering::Relaxed) & bit) != 0);
        let b1 = u8::from((slice.ready_p1.load(Ordering::Relaxed) & bit) != 0).wrapping_shl(1);
        let b2 = u8::from((slice.ready_p2.load(Ordering::Relaxed) & bit) != 0).wrapping_shl(2);
        b0 | b1 | b2
    }
}

/// Bit `p` is set when `by_priority[p] > 0`.
pub(crate) const fn priority_mask_of(by_priority: [u64; 3]) -> u8 {
    let b0 = if by_priority[0] > 0 { 1_u8 } else { 0 };
    let b1 = if by_priority[1] > 0 { 2_u8 } else { 0 };
    let b2 = if by_priority[2] > 0 { 4_u8 } else { 0 };
    b0 | b1 | b2
}

/// Cached shard summary values so atomics are written only when changed.
pub(super) struct Published {
    ready: u64,
    leased: u64,
    expiry: u64,
    ready_buckets: [TypeMask; 3],
    leased_buckets: TypeMask,
    mask: u8,
}

impl Published {
    pub(super) fn from_state(state: &ShardState) -> Self {
        let (ready_buckets, leased_buckets) = state.type_bucket_masks();
        Self {
            ready: state.ready(),
            leased: state.leased(),
            expiry: state.earliest_lease(),
            ready_buckets,
            leased_buckets,
            mask: priority_mask_of(state.ready_by_priority()),
        }
    }

    pub(super) fn sync(&mut self, summary: &ShardSummary, state: &ShardState) {
        let ready = state.ready();
        if ready != self.ready {
            self.ready = ready;
            summary.ready.store(ready, Ordering::Relaxed);
        }
        let leased = state.leased();
        if leased != self.leased {
            self.leased = leased;
            summary.leased.store(leased, Ordering::Relaxed);
        }
        let expiry = state.earliest_lease();
        if expiry != self.expiry {
            self.expiry = expiry;
            summary.expiry.store(expiry, Ordering::Relaxed);
        }
        let ([p0, p1, p2], leased_buckets) = state.type_bucket_masks();
        let [cur0, cur1, cur2] = &mut self.ready_buckets;
        for (word, slice) in summary.words.iter().enumerate() {
            store_word(p0.get(word), cur0.get_mut(word), &slice.ready_p0);
            store_word(p1.get(word), cur1.get_mut(word), &slice.ready_p1);
            store_word(p2.get(word), cur2.get_mut(word), &slice.ready_p2);
            store_word(
                leased_buckets.get(word),
                self.leased_buckets.get_mut(word),
                &slice.leased,
            );
        }
        let mask = priority_mask_of(state.ready_by_priority());
        if mask != self.mask {
            self.mask = mask;
            summary.priority_mask.store(mask, Ordering::Relaxed);
        }
    }
}

#[inline]
fn store_word(new: Option<&u64>, cur: Option<&mut u64>, target: &AtomicU64) {
    if let (Some(&new), Some(cur)) = (new, cur)
        && new != *cur
    {
        *cur = new;
        target.store(new, Ordering::Relaxed);
    }
}
