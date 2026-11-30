//! A sorted map kept in chunks of up to 64 entries, for the shard's
//! indexes that grow at their end: the removal schedule and the catalog's
//! large sets (ADR-026). A B-tree split at its end leaves each node a little
//! over half full, about 40 to 60 bytes an entry here; chunks filled at
//! the end are full, the size of their entries and little more.

mod set;
#[cfg(test)]
mod tests;

pub(super) use set::Set;

use std::collections::BTreeMap;
use std::ops::{Bound, RangeBounds};

/// Entries a chunk holds at most.
const CHUNK: usize = 64;
/// Where a full chunk splits for an entry inside it.
const HALF: usize = 32;
/// A chunk falling to this many entries joins a neighbour that has room.
const SMALL: usize = 15;

/// Entries by key, in chunks under the least key a chunk may hold: every
/// entry of a chunk is at or after its key and before the next chunk's.
pub(super) struct Ordered<K, V> {
    chunks: BTreeMap<K, Vec<(K, V)>>,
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

    /// Stores `value` under `key`, returning the value it replaced.
    pub(super) fn insert(&mut self, key: K, value: V) -> Option<V> {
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
            && let Some(last) = entries.pop()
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
                entries.insert(0, spilled);
                self.close(entries);
                return;
            }
            Some(_) => self
                .chunks
                .get_mut(chunk)
                .map(|entries| entries.split_off(HALF))
                .unwrap_or_default(),
            None => Vec::with_capacity(CHUNK),
        };
        after.push(spilled);
        self.close(after);
    }

    /// Takes the entry under `key` out.
    pub(super) fn remove(&mut self, key: &K) -> Option<V> {
        let (chunk, entries) = self.chunks.range_mut(..=key).next_back()?;
        let at = entries.binary_search_by(|(held, _)| held.cmp(key)).ok()?;
        let (_, value) = entries.remove(at);
        self.len = self.len.saturating_sub(1);
        // Only as a chunk empties or falls under a quarter, so a small
        // chunk between full ones is not looked at on every removal.
        let left = entries.len();
        if left == 0 {
            let chunk = chunk.clone();
            self.chunks.remove(&chunk);
        } else if left == SMALL {
            let chunk = chunk.clone();
            self.join(&chunk);
        }
        Some(value)
    }

    /// Joins the small chunk under `chunk` to a neighbour with room.
    fn join(&mut self, chunk: &K) {
        let here = self.chunks.get(chunk).map_or(0, Vec::len);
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
    fn from_sorted(entries: impl IntoIterator<Item = (K, V)>) -> Self {
        let mut ordered = Self::default();
        let mut chunk: Vec<(K, V)> = Vec::with_capacity(CHUNK);
        for entry in entries {
            if chunk.len() == CHUNK {
                ordered.close(std::mem::replace(&mut chunk, Vec::with_capacity(CHUNK)));
            }
            chunk.push(entry);
            ordered.len = ordered.len.saturating_add(1);
        }
        ordered.close(chunk);
        ordered
    }

    /// The keys in order, taken.
    fn into_keys(self) -> impl Iterator<Item = K> {
        self.chunks.into_values().flatten().map(|(key, _)| key)
    }

    fn close(&mut self, chunk: Vec<(K, V)>) {
        if let Some((first, _)) = chunk.first() {
            self.chunks.insert(first.clone(), chunk);
        }
    }

    pub(super) fn first_key_value(&self) -> Option<(&K, &V)> {
        let (_, entries) = self.chunks.first_key_value()?;
        entries.first().map(|(key, value)| (key, value))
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
                let low = match &start {
                    Bound::Included(key) => entries.partition_point(|(held, _)| held < key),
                    Bound::Excluded(key) => entries.partition_point(|(held, _)| held <= key),
                    Bound::Unbounded => 0,
                };
                let high = match &end {
                    Bound::Included(key) => entries.partition_point(|(held, _)| held <= key),
                    Bound::Excluded(key) => entries.partition_point(|(held, _)| held < key),
                    Bound::Unbounded => entries.len(),
                };
                entries.get(low..high).unwrap_or_default()
            })
            .map(|(key, value)| (key, value))
    }
}
