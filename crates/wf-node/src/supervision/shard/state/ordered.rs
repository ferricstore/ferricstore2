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

use set::{Put, chunk_put, deque_bounds};
use std::collections::{BTreeMap, VecDeque};
use std::ops::{Bound, RangeBounds};

/// Entries a chunk holds at most.
pub(super) const CHUNK: usize = 128;
/// Where a full chunk splits for an entry inside it.
const HALF: usize = 64;
/// Where a full `tail` splits on a non-monotonic insert, leaving room in the
/// closed chunk and keeping recent entries inline in `tail` to prevent
/// cascading same-millisecond spills.
const TAIL_SPLIT: usize = 104;
/// A chunk falling to this many entries joins a neighbour that has room.
const SMALL: usize = 31;

/// Entries by key, in chunks under the least key a chunk may hold: every
/// entry of a chunk is at or after its key and before the next chunk's.
/// The last chunk lives inline in `tail` so monotonic and near-end inserts
/// run in O(1) without touching the B-tree (ADR-026).
pub(super) struct Ordered<K, V> {
    chunks: BTreeMap<K, VecDeque<(K, V)>>,
    tail: VecDeque<(K, V)>,
    len: usize,
}

impl<K, V> Default for Ordered<K, V> {
    fn default() -> Self {
        Self {
            chunks: BTreeMap::new(),
            tail: VecDeque::new(),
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

    #[cfg(test)]
    fn chunk_count(&self) -> usize {
        self.chunks
            .len()
            .saturating_add(usize::from(!self.tail.is_empty()))
    }

    /// The key of the chunk that holds `key`'s place, if any chunk does.
    fn chunk_of(&self, key: &K) -> Option<K> {
        self.chunks
            .range(..=key)
            .next_back()
            .map(|(chunk, _)| chunk.clone())
    }

    pub(super) fn get(&self, key: &K) -> Option<&V> {
        if self.tail.front().is_some_and(|(first, _)| first <= key) {
            let at = self.tail.binary_search_by(|(held, _)| held.cmp(key)).ok()?;
            return self.tail.get(at).map(|(_, value)| value);
        }
        let (_, chunk) = self.chunks.range(..=key).next_back()?;
        let at = chunk.binary_search_by(|(held, _)| held.cmp(key)).ok()?;
        chunk.get(at).map(|(_, value)| value)
    }

    /// Stores `value` under `key`, returning the value it replaced.
    pub(super) fn insert(&mut self, key: K, value: V) -> Option<V> {
        // Fast path for monotonic tail inserts (removal schedule, due queues,
        // and completed catalog): append directly to inline `tail` with zero
        // B-tree traversal.
        if self.tail.back().is_none_or(|(last, _)| *last < key) {
            self.len = self.len.saturating_add(1);
            if self.tail.len() == CHUNK {
                let full = std::mem::replace(&mut self.tail, VecDeque::with_capacity(CHUNK));
                self.close(full);
            }
            self.tail.push_back((key, value));
            return None;
        }
        if self.chunks.is_empty() || self.tail.front().is_some_and(|(first, _)| *first <= key) {
            return self.insert_in_tail(key, value);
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
        match chunk_put(entries, key, value) {
            Put::Replaced(old) => Some(old),
            Put::Inserted => {
                self.len = self.len.saturating_add(1);
                None
            }
            Put::Spilled(spilled, last) => {
                self.len = self.len.saturating_add(1);
                let chunk = chunk.clone();
                self.spill((&chunk, last), spilled);
                None
            }
        }
    }

    /// Inserts `key` inside `self.tail`; any spill flushes the full tail into
    /// `chunks` and starts a new tail with the spilled entry.
    fn insert_in_tail(&mut self, key: K, value: V) -> Option<V> {
        match chunk_put(&mut self.tail, key, value) {
            Put::Replaced(old) => Some(old),
            Put::Inserted => {
                self.len = self.len.saturating_add(1);
                None
            }
            Put::Spilled(spilled, _) => {
                self.len = self.len.saturating_add(1);
                let mut fresh = VecDeque::with_capacity(CHUNK);
                fresh.extend(self.tail.drain(TAIL_SPLIT..));
                fresh.push_back(spilled);
                let closed = std::mem::replace(&mut self.tail, fresh);
                self.close(closed);
                None
            }
        }
    }

    /// Places `spilled`, past the end of the full chunk under `chunk`: at
    /// the front of the next chunk (or `tail`) when it has room, so every
    /// chunk but the last stays full as an index grows near its end; else in
    /// a new chunk after the later half of this one, or by itself when it is
    /// the `last`: a run in order before others leaves full chunks (ADR-054).
    fn spill(&mut self, (chunk, last): (&K, bool), spilled: (K, V)) {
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
            None if self.tail.len() < CHUNK => {
                self.tail.push_front(spilled);
                return;
            }
            _ if last => VecDeque::new(),
            _ => self
                .chunks
                .get_mut(chunk)
                .map(|entries| entries.split_off(HALF))
                .unwrap_or_default(),
        };
        after.push_back(spilled);
        self.close(after);
    }

    /// Replaces the value under an existing `key` in place without inserting.
    pub(super) fn replace(&mut self, key: &K, value: V) -> Option<V> {
        let entries =
            if self.chunks.is_empty() || self.tail.front().is_some_and(|(first, _)| first <= key) {
                &mut self.tail
            } else {
                self.chunks.range_mut(..=key).next_back()?.1
            };
        let at = entries.binary_search_by(|(held, _)| held.cmp(key)).ok()?;
        let (_, held) = entries.get_mut(at)?;
        Some(std::mem::replace(held, value))
    }

    /// Takes the entry under `key` out.
    pub(super) fn remove(&mut self, key: &K) -> Option<V> {
        if self.chunks.is_empty() || self.tail.front().is_some_and(|(first, _)| first <= key) {
            return self.remove_in_tail(key);
        }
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

    fn remove_in_tail(&mut self, key: &K) -> Option<V> {
        let value = if self.tail.front().is_some_and(|(head, _)| head == key) {
            self.tail.pop_front()?.1
        } else {
            let at = self.tail.binary_search_by(|(held, _)| held.cmp(key)).ok()?;
            self.tail.remove(at)?.1
        };
        self.len = self.len.saturating_sub(1);
        let left = self.tail.len();
        if left == 0 {
            if let Some((_, prev)) = self.chunks.pop_last() {
                self.tail = prev;
            }
        } else if left == SMALL
            && self
                .chunks
                .last_key_value()
                .is_some_and(|(_, prev)| left.saturating_add(prev.len()) <= CHUNK)
            && let Some((_, mut prev)) = self.chunks.pop_last()
        {
            prev.extend(std::mem::take(&mut self.tail));
            self.tail = prev;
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
        match next {
            Some((next, len)) if here.saturating_add(len) <= CHUNK => {
                let moved = self.chunks.remove(&next).unwrap_or_default();
                if let Some(entries) = self.chunks.get_mut(chunk) {
                    entries.extend(moved);
                }
                return;
            }
            None if here.saturating_add(self.tail.len()) <= CHUNK => {
                let mut moved = self.chunks.remove(chunk).unwrap_or_default();
                moved.extend(std::mem::take(&mut self.tail));
                self.tail = moved;
                return;
            }
            _ => {}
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
        let entries = std::mem::take(&mut self.chunks)
            .into_values()
            .flatten()
            .chain(std::mem::take(&mut self.tail));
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
        ordered.tail = chunk;
        ordered
    }

    /// The entries in order, taken.
    pub(super) fn into_entries(self) -> impl Iterator<Item = (K, V)> {
        self.chunks.into_values().flatten().chain(self.tail)
    }

    /// The keys in order, taken.
    #[cfg(test)]
    fn into_keys(self) -> impl Iterator<Item = K> {
        self.into_entries().map(|(key, _)| key)
    }

    fn close(&mut self, chunk: VecDeque<(K, V)>) {
        if let Some((first, _)) = chunk.front() {
            self.chunks.insert(first.clone(), chunk);
        }
    }

    pub(super) fn first_key_value(&self) -> Option<(&K, &V)> {
        let entries = self
            .chunks
            .first_key_value()
            .map_or(&self.tail, |(_, entries)| entries);
        entries.front().map(|(key, value)| (key, value))
    }

    /// The entries in key order.
    pub(super) fn iter(&self) -> impl DoubleEndedIterator<Item = (&K, &V)> {
        self.chunks
            .values()
            .flatten()
            .chain(self.tail.iter())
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
        let tail_bounds = if empty || self.tail.is_empty() {
            0..0
        } else {
            deque_bounds(&self.tail, &start, &end)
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
            .chain(self.tail.range(tail_bounds))
            .map(|(key, value)| (key, value))
    }
}
