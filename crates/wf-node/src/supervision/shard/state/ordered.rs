//! A sorted map kept in chunks of up to 64 entries, for the shard's
//! indexes that grow at their end and drain from their front: the removal
//! schedule, the due queues, and the catalog's sets (ADR-026). Each chunk
//! is a [`VecDeque`] so tail appends and front removals are O(1) without
//! shifting entries, while filled chunks stay compact.

mod set;
#[cfg(test)]
mod tests;

pub(super) use set::OrderedMap;
#[cfg(test)]
pub(super) use set::Set;

use std::collections::{BTreeMap, VecDeque};
use std::ops::{Bound, RangeBounds};

/// Entries a chunk holds at most.
const CHUNK: usize = 64;
/// Where a full chunk splits for an entry inside it.
const HALF: usize = 32;
/// A chunk falling to this many entries joins a neighbour that has room.
const SMALL: usize = 15;

/// Partition point on a sorted [`VecDeque`] over its two contiguous slices.
pub(super) fn deque_partition_point<T>(
    deque: &VecDeque<T>,
    mut pred: impl FnMut(&T) -> bool,
) -> usize {
    let (first, second) = deque.as_slices();
    if let Some(last) = first.last()
        && pred(last)
    {
        first.len().saturating_add(second.partition_point(pred))
    } else {
        first.partition_point(pred)
    }
}

/// Slice bounds inside a sorted [`VecDeque`] for `start..end`.
pub(super) fn deque_bounds<K: Ord, V>(
    entries: &VecDeque<(K, V)>,
    start: &Bound<K>,
    end: &Bound<K>,
) -> std::ops::Range<usize> {
    let low = match start {
        Bound::Included(key) => deque_partition_point(entries, |(held, _)| held < key),
        Bound::Excluded(key) => deque_partition_point(entries, |(held, _)| held <= key),
        Bound::Unbounded => 0,
    };
    let high = match end {
        Bound::Included(key) => deque_partition_point(entries, |(held, _)| held <= key),
        Bound::Excluded(key) => deque_partition_point(entries, |(held, _)| held < key),
        Bound::Unbounded => entries.len(),
    };
    low.min(high)..high
}

/// Entries by key, in chunks under the least key a chunk may hold: every
/// entry of a chunk is at or after its key and before the next chunk's.
pub(super) struct Ordered<K, V> {
    chunks: BTreeMap<K, VecDeque<(K, V)>>,
    len: usize,
}

impl<K, V> Default for Ordered<K, V> {
    fn default() -> Self {
        Self {
            chunks: BTreeMap::new(),
            len: 0,
        }
    }
}

impl<K: Ord + Clone, V> Ordered<K, V> {
    pub(super) const fn len(&self) -> usize {
        self.len
    }

    #[cfg(test)]
    const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The key of the chunk that holds `key`'s place, if any chunk does.
    fn chunk_of(&self, key: &K) -> Option<K> {
        self.chunks
            .range(..=key)
            .next_back()
            .map(|(chunk, _)| chunk.clone())
    }

    #[cfg(test)]
    fn get(&self, key: &K) -> Option<&V> {
        let chunk = self.chunks.get(&self.chunk_of(key)?)?;
        let at = chunk.binary_search_by(|(held, _)| held.cmp(key)).ok()?;
        chunk.get(at).map(|(_, value)| value)
    }

    /// Appends `(key, value)` past the end of the last chunk in O(1), opening
    /// a fresh tail chunk if the last one is full.
    fn push_tail(&mut self, key: K, value: V) {
        self.len = self.len.saturating_add(1);
        if let Some((_, entries)) = self.chunks.iter_mut().next_back()
            && entries.len() < CHUNK
        {
            entries.push_back((key, value));
            return;
        }
        let mut fresh = VecDeque::with_capacity(CHUNK);
        fresh.push_back((key, value));
        self.close(fresh);
    }

    /// Stores `value` under `key`, returning the value it replaced.
    pub(super) fn insert(&mut self, key: K, value: V) -> Option<V> {
        // Fast path for monotonic or near-end inserts (removal schedule,
        // due queues, and completed catalog): inspect the last chunk directly.
        if let Some((last_key, entries)) = self.chunks.iter().next_back() {
            if entries.back().is_some_and(|(tail, _)| *tail < key) {
                self.push_tail(key, value);
                return None;
            }
            if *last_key <= key {
                return self.insert_in_last(key, value);
            }
        }
        // One lookup, and no copy of a chunk's key unless it spills.
        let Some((chunk, entries)) = self.chunks.range_mut(..=&key).next_back() else {
            // Before every chunk: the first one now starts at `key`.
            let first = self
                .chunks
                .pop_first()
                .map(|(_, first)| first)
                .unwrap_or_default();
            self.chunks.insert(key.clone(), first);
            return self.insert(key, value);
        };
        let at = match entries.binary_search_by(|(held, _)| held.cmp(&key)) {
            Ok(at) => {
                return entries
                    .get_mut(at)
                    .map(|(_, held)| std::mem::replace(held, value));
            }
            Err(at) => at,
        };
        self.len = self.len.saturating_add(1);
        if entries.len() < CHUNK {
            entries.insert(at, (key, value));
            return None;
        }
        // A full chunk: its last entry, or this one past its end, spills.
        let spilled = if at < entries.len()
            && let Some(last) = entries.pop_back()
        {
            entries.insert(at, (key, value));
            last
        } else {
            (key, value)
        };
        let chunk = chunk.clone();
        self.spill(&chunk, spilled);
        None
    }

    /// Inserts `key` inside the last chunk when `key >= last_chunk_key` and
    /// `key <= last_entry_key`; since there is no next chunk, any spill opens
    /// a new tail chunk directly.
    fn insert_in_last(&mut self, key: K, value: V) -> Option<V> {
        let (_, entries) = self.chunks.iter_mut().next_back()?;
        let at = match entries.binary_search_by(|(held, _)| held.cmp(&key)) {
            Ok(at) => {
                return entries
                    .get_mut(at)
                    .map(|(_, held)| std::mem::replace(held, value));
            }
            Err(at) => at,
        };
        self.len = self.len.saturating_add(1);
        if entries.len() < CHUNK {
            entries.insert(at, (key, value));
            return None;
        }
        let spilled = if at < entries.len()
            && let Some(last) = entries.pop_back()
        {
            entries.insert(at, (key, value));
            last
        } else {
            (key, value)
        };
        let mut after = VecDeque::with_capacity(CHUNK);
        after.push_back(spilled);
        self.close(after);
        None
    }

    /// Places `spilled`, past the end of the full chunk under `chunk`: at
    /// the front of the next chunk when it has room, so every chunk but
    /// the last stays full as an index grows near its end; else in a new
    /// chunk, after the later half of this one when the next is full too.
    fn spill(&mut self, chunk: &K, spilled: (K, V)) {
        let next = self
            .chunks
            .range((Bound::Excluded(chunk), Bound::Unbounded))
            .next()
            .map(|(key, entries)| (key.clone(), entries.len()));
        let mut after = match next {
            Some((next, len)) if len < CHUNK => {
                let mut entries = self.chunks.remove(&next).unwrap_or_default();
                entries.push_front(spilled);
                self.close(entries);
                return;
            }
            Some(_) => self
                .chunks
                .get_mut(chunk)
                .map(|entries| entries.split_off(HALF))
                .unwrap_or_default(),
            None => VecDeque::with_capacity(CHUNK),
        };
        after.push_back(spilled);
        self.close(after);
    }

    /// Takes the entry under `key` out.
    pub(super) fn remove(&mut self, key: &K) -> Option<V> {
        // O(1) front-pop fast path for FIFO queues, queued/running catalogs,
        // and front-to-back retention sweeps.
        if let Some((first_key, entries)) = self.chunks.iter_mut().next()
            && entries.front().is_some_and(|(head, _)| head == key)
        {
            let (_, value) = entries.pop_front()?;
            self.len = self.len.saturating_sub(1);
            let left = entries.len();
            if left == 0 || left == SMALL {
                let first_key = first_key.clone();
                self.rebalance_after_remove(&first_key, left);
            }
            return Some(value);
        }
        let (chunk, entries) = self.chunks.range_mut(..=key).next_back()?;
        let at = entries.binary_search_by(|(held, _)| held.cmp(key)).ok()?;
        let (_, value) = entries.remove(at)?;
        self.len = self.len.saturating_sub(1);
        let left = entries.len();
        if left == 0 || left == SMALL {
            let chunk = chunk.clone();
            self.rebalance_after_remove(&chunk, left);
        }
        Some(value)
    }

    fn rebalance_after_remove(&mut self, chunk: &K, left: usize) {
        if left == 0 {
            self.chunks.remove(chunk);
        } else if left == SMALL {
            self.join(chunk);
        }
    }

    /// Joins the small chunk under `chunk` to a neighbour with room.
    fn join(&mut self, chunk: &K) {
        let here = self.chunks.get(chunk).map_or(0, VecDeque::len);
        let next = self
            .chunks
            .range((Bound::Excluded(chunk), Bound::Unbounded))
            .next()
            .map(|(key, entries)| (key.clone(), entries.len()));
        if let Some((next, len)) = next
            && here.saturating_add(len) <= CHUNK
        {
            let moved = self.chunks.remove(&next).unwrap_or_default();
            if let Some(entries) = self.chunks.get_mut(chunk) {
                entries.extend(moved);
            }
            return;
        }
        let before = self
            .chunks
            .range(..chunk)
            .next_back()
            .map(|(key, entries)| (key.clone(), entries.len()));
        if let Some((before, len)) = before
            && here.saturating_add(len) <= CHUNK
        {
            let moved = self.chunks.remove(chunk).unwrap_or_default();
            if let Some(entries) = self.chunks.get_mut(&before) {
                entries.extend(moved);
            }
        }
    }

    /// Fills every chunk but the last, as after a restore that added
    /// entries out of order.
    pub(super) fn pack(&mut self) {
        let entries = std::mem::take(&mut self.chunks).into_values().flatten();
        *self = Self::from_sorted(entries);
    }

    /// `entries`, in key order, in full chunks.
    pub(super) fn from_sorted(entries: impl IntoIterator<Item = (K, V)>) -> Self {
        let mut ordered = Self::default();
        let mut chunk: VecDeque<(K, V)> = VecDeque::with_capacity(CHUNK);
        for entry in entries {
            if chunk.len() == CHUNK {
                ordered.close(std::mem::replace(
                    &mut chunk,
                    VecDeque::with_capacity(CHUNK),
                ));
            }
            chunk.push_back(entry);
            ordered.len = ordered.len.saturating_add(1);
        }
        ordered.close(chunk);
        ordered
    }

    /// The entries in order, taken.
    pub(super) fn into_entries(self) -> impl Iterator<Item = (K, V)> {
        self.chunks.into_values().flatten()
    }

    /// The keys in order, taken.
    #[cfg(test)]
    fn into_keys(self) -> impl Iterator<Item = K> {
        self.chunks.into_values().flatten().map(|(key, _)| key)
    }

    fn close(&mut self, chunk: VecDeque<(K, V)>) {
        if let Some((first, _)) = chunk.front() {
            self.chunks.insert(first.clone(), chunk);
        }
    }

    pub(super) fn first_key_value(&self) -> Option<(&K, &V)> {
        let (_, entries) = self.chunks.first_key_value()?;
        entries.front().map(|(key, value)| (key, value))
    }

    /// The entries in key order.
    pub(super) fn iter(&self) -> impl DoubleEndedIterator<Item = (&K, &V)> {
        self.chunks
            .values()
            .flatten()
            .map(|(key, value)| (key, value))
    }

    /// The entries with keys in `range`, in key order.
    pub(super) fn range<R: RangeBounds<K>>(
        &self,
        range: R,
    ) -> impl DoubleEndedIterator<Item = (&K, &V)> {
        let start = range.start_bound().cloned();
        let end = range.end_bound().cloned();
        let from = match &start {
            Bound::Included(key) | Bound::Excluded(key) => {
                self.chunk_of(key).map_or(Bound::Unbounded, Bound::Included)
            }
            Bound::Unbounded => Bound::Unbounded,
        };
        let empty = match (&start, &end) {
            (
                Bound::Included(low) | Bound::Excluded(low),
                Bound::Included(high) | Bound::Excluded(high),
            ) => low > high,
            _ => false,
        };
        // The chunks that can hold an entry in range: from the one holding
        // its start to the last one starting before its end.
        let chunks = (!empty).then(|| self.chunks.range((from, end.clone())));
        chunks
            .into_iter()
            .flatten()
            .flat_map(move |(_, entries)| {
                let bounds = deque_bounds(entries, &start, &end);
                entries.range(bounds)
            })
            .map(|(key, value)| (key, value))
    }
}
