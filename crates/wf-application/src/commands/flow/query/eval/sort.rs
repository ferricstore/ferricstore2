//! Stack sort keys (`OrderPrefix` / `SmallSortKey`) and bounded top-k
//! selection for zero-`Term` query execution.

use std::cmp::Ordering;
use std::collections::BinaryHeap;

use sha2::{Digest, Sha256};

use super::super::Query;
use super::super::cursor::Key;
use super::super::error::Failure;
use super::super::field::Field;
use super::super::fql::Direction;
use super::super::run;
use super::{RowRef, Scalar, StubRow, builtin_scalar, stub_scalar};

/// Stack-allocated `order_by` sort-key prefix (max 2 fields × 10 bytes = 20B).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OrderPrefix {
    bytes: [u8; 24],
    len: u8,
}

impl OrderPrefix {
    /// Borrowed prefix bytes.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        self.bytes.get(..usize::from(self.len)).unwrap_or(&[])
    }

    fn push(&mut self, byte: u8) {
        let at = usize::from(self.len);
        if let Some(slot) = self.bytes.get_mut(at) {
            *slot = byte;
            self.len = self.len.saturating_add(1);
        }
    }

    fn push_component(&mut self, value: Option<Scalar<'_>>, direction: Direction) {
        let flip = |byte: u8| {
            if direction == Direction::Desc {
                !byte
            } else {
                byte
            }
        };
        match value {
            None => self.push(0xFF),
            Some(Scalar::Nil) => self.push(0xFE),
            Some(Scalar::Int(number)) => {
                self.push(flip(0x30));
                for byte in (number.cast_unsigned() ^ (1 << 63)).to_be_bytes() {
                    self.push(flip(byte));
                }
            }
            Some(Scalar::Bin(text)) => {
                self.push(flip(0x40));
                for &byte in text {
                    self.push(flip(byte));
                }
                self.push(flip(0));
            }
        }
    }

    /// Computes the order prefix of `row` without hashing `id`.
    #[must_use]
    pub fn of_row(row: &RowRef<'_>, order_by: &[(Field, Direction)]) -> Self {
        let mut prefix = Self {
            bytes: [0; 24],
            len: 0,
        };
        for (field, direction) in order_by {
            prefix.push_component(builtin_scalar(row, field), *direction);
        }
        prefix
    }

    /// Computes the order prefix of `stub` without hashing `id`.
    #[must_use]
    pub fn of_stub(stub: &StubRow<'_>, order_by: &[(Field, Direction)]) -> Self {
        let mut prefix = Self {
            bytes: [0; 24],
            len: 0,
        };
        for (field, direction) in order_by {
            prefix.push_component(stub_scalar(stub, field), *direction);
        }
        prefix
    }

    /// Appends `0x60 || sha256(id)` to produce the full [`SmallSortKey`].
    #[must_use]
    pub fn with_id(&self, id: &[u8]) -> SmallSortKey {
        let mut bytes = [0_u8; 58];
        let plen = usize::from(self.len);
        if let Some(dst) = bytes.get_mut(..plen) {
            dst.copy_from_slice(self.as_slice());
        }
        if let Some(tag) = bytes.get_mut(plen) {
            *tag = 0x60;
        }
        let hash = Sha256::digest(id);
        let start = plen.saturating_add(1);
        let end = start.saturating_add(32);
        if let Some(dst) = bytes.get_mut(start..end) {
            dst.copy_from_slice(&hash);
        }
        SmallSortKey {
            bytes,
            len: u8::try_from(end).unwrap_or(58),
            prefix_len: self.len,
        }
    }
}

/// Full stack-allocated sort key (`order_prefix || 0x60 || sha256(id)`, `<= 53B`),
/// identical byte-for-byte to the reference evaluator's `sort_key`.
#[derive(Clone, Copy, Debug)]
pub struct SmallSortKey {
    bytes: [u8; 58],
    len: u8,
    prefix_len: u8,
}

impl SmallSortKey {
    /// Full key bytes.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        self.bytes.get(..usize::from(self.len)).unwrap_or(&[])
    }

    /// Order prefix bytes (before `0x60 || sha256(id)`).
    #[must_use]
    pub fn prefix_slice(&self) -> &[u8] {
        self.bytes
            .get(..usize::from(self.prefix_len))
            .unwrap_or(&[])
    }
}

impl PartialEq for SmallSortKey {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for SmallSortKey {}

impl PartialOrd for SmallSortKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SmallSortKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_slice().cmp(other.as_slice())
    }
}

struct HeapItem<T> {
    key: SmallSortKey,
    value: T,
}

impl<T> PartialEq for HeapItem<T> {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}

impl<T> Eq for HeapItem<T> {}

impl<T> PartialOrd for HeapItem<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T> Ord for HeapItem<T> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key.cmp(&other.key)
    }
}

/// Bounded streaming top-k collector (keeps the `wanted <= 101` least keys in
/// a max-heap) that compares `OrderPrefix` before computing `Sha256(id)`.
pub struct BoundedTopK<T> {
    wanted: usize,
    after: Option<Vec<u8>>,
    heap: BinaryHeap<HeapItem<T>>,
}

impl<T> BoundedTopK<T> {
    /// Opens `query`'s cursor and allocates a heap bounded to `limit + 1`.
    ///
    /// # Errors
    /// An invalid or expired cursor.
    pub fn new(query: &Query, key: &Key, now_ms: u64) -> Result<Self, Failure> {
        let after = run::opened(query, key, now_ms)?;
        let wanted = query.limit.unwrap_or(1).saturating_add(1);
        Ok(Self {
            wanted,
            after,
            heap: BinaryHeap::with_capacity(wanted.saturating_add(1)),
        })
    }

    /// Whether the heap already holds `limit + 1` candidates.
    #[must_use]
    pub fn is_full(&self) -> bool {
        self.heap.len() >= self.wanted
    }

    /// Whether `prefix` is strictly worse than the current `limit + 1`-th heap
    /// entry's prefix (so no candidate with `>= prefix` can ever enter).
    #[must_use]
    pub fn exceeds_worst_prefix(&self, prefix: &OrderPrefix) -> bool {
        if self.heap.len() < self.wanted {
            return false;
        }
        let Some(worst) = self.heap.peek() else {
            return false;
        };
        let prefix_bytes = prefix.as_slice();
        let worst_prefix = worst.key.prefix_slice();
        prefix_bytes.len() == worst_prefix.len() && prefix_bytes > worst_prefix
    }

    /// Whether a candidate with precomputed `prefix` and `id` could beat the
    /// cursor and enter the top-k heap, avoiding `Sha256(id)` unless a prefix
    /// ties with the cursor or the heap boundary.
    #[must_use]
    pub fn may_accept(&self, prefix: &OrderPrefix, id: &[u8]) -> bool {
        let prefix_bytes = prefix.as_slice();
        let mut need_full = false;
        if let Some(after) = &self.after {
            let after_prefix = after.get(..prefix_bytes.len()).unwrap_or(after.as_slice());
            if prefix_bytes < after_prefix {
                return false;
            }
            need_full |= prefix_bytes == after_prefix
                || after.len() != prefix_bytes.len().saturating_add(33);
        }
        let worst = (self.heap.len() >= self.wanted)
            .then(|| self.heap.peek())
            .flatten();
        if let Some(worst) = worst {
            let worst_prefix = worst.key.prefix_slice();
            if worst_prefix.len() == prefix_bytes.len() && prefix_bytes > worst_prefix {
                return false;
            }
            need_full |= worst_prefix.len() != prefix_bytes.len() || prefix_bytes == worst_prefix;
        }
        if !need_full {
            return true;
        }
        let full = prefix.with_id(id);
        if self
            .after
            .as_ref()
            .is_some_and(|after| full.as_slice() <= after.as_slice())
        {
            return false;
        }
        worst.is_none_or(|w| full < w.key)
    }

    /// Offers a candidate with precomputed `prefix` and `id`, invoking `build`
    /// ONLY if the candidate beats the cursor AND enters the top-k heap.
    pub fn offer(&mut self, prefix: OrderPrefix, id: &[u8], build: impl FnOnce() -> T) {
        let prefix_bytes = prefix.as_slice();
        if let Some(after) = &self.after {
            let after_prefix = after.get(..prefix_bytes.len()).unwrap_or(after.as_slice());
            if prefix_bytes < after_prefix {
                return;
            }
        }
        if self.heap.len() >= self.wanted
            && let Some(worst) = self.heap.peek()
            && prefix_bytes > worst.key.prefix_slice()
        {
            return;
        }
        let full = prefix.with_id(id);
        if let Some(after) = &self.after
            && full.as_slice() <= after.as_slice()
        {
            return;
        }
        if self.heap.len() >= self.wanted
            && let Some(worst) = self.heap.peek()
            && full >= worst.key
        {
            return;
        }
        self.heap.push(HeapItem {
            key: full,
            value: build(),
        });
        if self.heap.len() > self.wanted {
            let _ = self.heap.pop();
        }
    }

    /// Drains the winning items sorted in ascending sort-key order.
    #[must_use]
    pub fn into_sorted_vec(self) -> Vec<(SmallSortKey, T)> {
        self.heap
            .into_sorted_vec()
            .into_iter()
            .map(|item| (item.key, item.value))
            .collect()
    }
}
