//! The shard's sorted index collections (ADR-026): a sorted [`VecDeque`]
//! while small (giving O(1) tail appends and O(1) front removals with zero
//! B-tree leaf shifting), promoting to chunked [`Ordered`] once large so
//! memory stays compact and middle lookups remain O(log N).

#[cfg(test)]
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::ops::{Bound, RangeBounds};

use super::{CHUNK, Ordered};

/// Outcome of inserting into one bounded chunk.
pub(super) enum Put<K, V> {
    Replaced(V),
    Inserted,
    /// The entry past the chunk's end: its last one, or with `true` the new
    /// one, which goes after them all.
    Spilled((K, V), bool),
}

/// Inserts `(key, value)` into a sorted chunk of at most [`CHUNK`] entries.
pub(super) fn chunk_put<K: Ord, V>(entries: &mut VecDeque<(K, V)>, key: K, value: V) -> Put<K, V> {
    let at = if entries.front().is_some_and(|(first, _)| key < *first) {
        0
    } else {
        match entries.binary_search_by(|(held, _)| held.cmp(&key)) {
            Ok(at) => {
                if let Some((_, held)) = entries.get_mut(at) {
                    return Put::Replaced(std::mem::replace(held, value));
                }
                at
            }
            Err(at) => at,
        }
    };
    if entries.len() < CHUNK {
        entries.insert(at, (key, value));
        return Put::Inserted;
    }
    if at < entries.len()
        && let Some(last) = entries.pop_back()
    {
        entries.insert(at, (key, value));
        Put::Spilled(last, false)
    } else {
        Put::Spilled((key, value), true)
    }
}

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

/// Members past which `OrderedMap` moves from a single deque to chunks.
const MAP_MANY: usize = 512;
/// Members under which `OrderedMap` in chunks moves back to a single deque.
const MAP_FEW: usize = 128;

#[cfg(test)]
const SET_MANY: usize = 1024;
#[cfg(test)]
const SET_FEW: usize = 256;

/// Inserts `(key, value)` into a sorted [`VecDeque`], O(1) at either end.
fn deque_insert<K: Ord, V>(deque: &mut VecDeque<(K, V)>, key: K, value: V) -> Option<V> {
    if deque.back().is_none_or(|(last, _)| *last < key) {
        deque.push_back((key, value));
        return None;
    }
    if deque.front().is_some_and(|(first, _)| key < *first) {
        deque.push_front((key, value));
        return None;
    }
    match deque.binary_search_by(|(held, _)| held.cmp(&key)) {
        Ok(at) => deque
            .get_mut(at)
            .map(|(_, held)| std::mem::replace(held, value)),
        Err(at) => {
            deque.insert(at, (key, value));
            None
        }
    }
}

/// Removes `key` from a sorted [`VecDeque`], O(1) at either end.
fn deque_remove<K: Ord, V>(deque: &mut VecDeque<(K, V)>, key: &K) -> Option<V> {
    let removed = if deque.front().is_some_and(|(first, _)| first == key) {
        deque.pop_front().map(|(_, value)| value)
    } else if deque.back().is_some_and(|(last, _)| last == key) {
        deque.pop_back().map(|(_, value)| value)
    } else {
        let at = deque.binary_search_by(|(held, _)| held.cmp(key)).ok()?;
        deque.remove(at).map(|(_, value)| value)
    };
    if deque.is_empty() && deque.capacity() > 128 {
        deque.shrink_to(16);
    }
    removed
}

/// Key-value entries in key order: sorted deque while few, chunked once many.
pub(in super::super) enum OrderedMap<K, V> {
    Few(VecDeque<(K, V)>),
    Many(Ordered<K, V>),
}

impl<K, V> Default for OrderedMap<K, V> {
    fn default() -> Self {
        Self::Few(VecDeque::new())
    }
}

impl<K: Ord + Clone, V> OrderedMap<K, V> {
    /// Stores `value` under `key`, returning any previous value.
    pub(in super::super) fn insert(&mut self, key: K, value: V) -> Option<V> {
        match self {
            Self::Few(deque) => {
                let replaced = deque_insert(deque, key, value);
                if deque.len() > MAP_MANY {
                    let entries = std::mem::take(deque);
                    *self = Self::Many(Ordered::from_sorted(entries));
                }
                replaced
            }
            Self::Many(chunks) => chunks.insert(key, value),
        }
    }

    /// Replaces the value under an existing `key` in place without inserting.
    pub(in super::super) fn replace(&mut self, key: &K, value: V) -> Option<V> {
        match self {
            Self::Few(deque) => {
                let at = deque.binary_search_by(|(held, _)| held.cmp(key)).ok()?;
                let (_, held) = deque.get_mut(at)?;
                Some(std::mem::replace(held, value))
            }
            Self::Many(chunks) => chunks.replace(key, value),
        }
    }

    /// Takes the entry under `key` out.
    pub(in super::super) fn remove(&mut self, key: &K) -> Option<V> {
        match self {
            Self::Few(deque) => deque_remove(deque, key),
            Self::Many(chunks) => {
                let removed = chunks.remove(key);
                if chunks.len() < MAP_FEW {
                    let entries = std::mem::take(chunks).into_entries();
                    *self = Self::Few(entries.collect());
                }
                removed
            }
        }
    }

    pub(in super::super) fn get(&self, key: &K) -> Option<&V> {
        match self {
            Self::Few(deque) => {
                let at = deque.binary_search_by(|(held, _)| held.cmp(key)).ok()?;
                deque.get(at).map(|(_, value)| value)
            }
            Self::Many(chunks) => chunks.get(key),
        }
    }

    pub(in super::super) fn contains_key(&self, key: &K) -> bool {
        match self {
            Self::Few(deque) => deque.binary_search_by(|(held, _)| held.cmp(key)).is_ok(),
            Self::Many(chunks) => chunks.get(key).is_some(),
        }
    }

    pub(in super::super) fn len(&self) -> usize {
        match self {
            Self::Few(deque) => deque.len(),
            Self::Many(chunks) => chunks.len(),
        }
    }

    pub(in super::super) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(in super::super) fn first_key_value(&self) -> Option<(&K, &V)> {
        match self {
            Self::Few(deque) => deque.front().map(|(key, value)| (key, value)),
            Self::Many(chunks) => chunks.first_key_value(),
        }
    }

    /// Fills its chunks after a restore added members out of order.
    pub(in super::super) fn pack(&mut self) {
        if let Self::Many(chunks) = self {
            chunks.pack();
        }
    }

    pub(in super::super) fn iter(&self) -> impl DoubleEndedIterator<Item = (&K, &V)> {
        match self {
            Self::Few(deque) => Walk::Few(deque.iter().map(|(key, value)| (key, value))),
            Self::Many(chunks) => Walk::Many(chunks.iter()),
        }
    }

    pub(in super::super) fn range<R: RangeBounds<K>>(
        &self,
        range: R,
    ) -> impl DoubleEndedIterator<Item = (&K, &V)> {
        match self {
            Self::Few(deque) => {
                let start = range.start_bound().cloned();
                let end = range.end_bound().cloned();
                let empty = match (&start, &end) {
                    (
                        Bound::Included(low) | Bound::Excluded(low),
                        Bound::Included(high) | Bound::Excluded(high),
                    ) => low > high,
                    _ => false,
                };
                let bounds = if empty {
                    0..0
                } else {
                    deque_bounds(deque, &start, &end)
                };
                Walk::Few(deque.range(bounds).map(|(key, value)| (key, value)))
            }
            Self::Many(chunks) => Walk::Many(chunks.range(range)),
        }
    }
}

/// Keys in order.
#[cfg(test)]
pub(in super::super) enum Set<K> {
    Few(BTreeSet<K>),
    Many(Ordered<K, ()>),
}

#[cfg(test)]
impl<K> Default for Set<K> {
    fn default() -> Self {
        Self::Few(BTreeSet::new())
    }
}

#[cfg(test)]
impl<K: Ord + Clone> Set<K> {
    /// Adds `key`; false when it was there.
    pub(in super::super) fn insert(&mut self, key: K) -> bool {
        match self {
            Self::Few(set) => {
                let added = set.insert(key);
                if set.len() > SET_MANY {
                    let keys = std::mem::take(set).into_iter().map(|key| (key, ()));
                    *self = Self::Many(Ordered::from_sorted(keys));
                }
                added
            }
            Self::Many(chunks) => chunks.insert(key, ()).is_none(),
        }
    }

    /// Takes `key` out; false when it was not there.
    pub(in super::super) fn remove(&mut self, key: &K) -> bool {
        match self {
            Self::Few(set) => set.remove(key),
            Self::Many(chunks) => {
                let removed = chunks.remove(key).is_some();
                if chunks.len() < SET_FEW {
                    *self = Self::Few(std::mem::take(chunks).into_keys().collect());
                }
                removed
            }
        }
    }

    pub(in super::super) fn len(&self) -> usize {
        match self {
            Self::Few(set) => set.len(),
            Self::Many(chunks) => chunks.len(),
        }
    }

    pub(in super::super) fn iter(&self) -> impl DoubleEndedIterator<Item = &K> {
        match self {
            Self::Few(set) => Walk::Few(set.iter()),
            Self::Many(chunks) => Walk::Many(chunks.iter().map(|(key, ())| key)),
        }
    }

    pub(in super::super) fn range<R: RangeBounds<K>>(
        &self,
        range: R,
    ) -> impl DoubleEndedIterator<Item = &K> {
        match self {
            Self::Few(set) => Walk::Few(set.range(range)),
            Self::Many(chunks) => Walk::Many(chunks.range(range).map(|(key, ())| key)),
        }
    }
}

/// A walk of either kind of collection.
enum Walk<A, B> {
    Few(A),
    Many(B),
}

impl<T, A: Iterator<Item = T>, B: Iterator<Item = T>> Iterator for Walk<A, B> {
    type Item = T;

    fn next(&mut self) -> Option<T> {
        match self {
            Self::Few(walk) => walk.next(),
            Self::Many(walk) => walk.next(),
        }
    }
}

impl<T, A, B> DoubleEndedIterator for Walk<A, B>
where
    A: DoubleEndedIterator<Item = T>,
    B: DoubleEndedIterator<Item = T>,
{
    fn next_back(&mut self) -> Option<T> {
        match self {
            Self::Few(walk) => walk.next_back(),
            Self::Many(walk) => walk.next_back(),
        }
    }
}
