//! The catalog's collections (ADR-026): a B-tree while few, as a queue's set
//! that fills at one end and empties at the other mostly is, where a B-tree is
//! cheaper; in full chunks once many, as a set of finished Flows growing at
//! its end is, where chunks take about half the memory.

use std::collections::BTreeMap;
#[cfg(test)]
use std::collections::BTreeSet;
use std::ops::RangeBounds;

use super::Ordered;

/// Members past which a collection moves to chunks.
const MANY: usize = 1024;
/// Members under which a collection in chunks moves back to a B-tree.
const FEW: usize = 256;

/// Key-value entries in key order, B-tree while few and chunked once many.
pub(in super::super) enum OrderedMap<K, V> {
    Few(BTreeMap<K, V>),
    Many(Ordered<K, V>),
}

impl<K, V> Default for OrderedMap<K, V> {
    fn default() -> Self {
        Self::Few(BTreeMap::new())
    }
}

impl<K: Ord + Clone, V> OrderedMap<K, V> {
    /// Stores `value` under `key`, returning any previous value.
    pub(in super::super) fn insert(&mut self, key: K, value: V) -> Option<V> {
        match self {
            Self::Few(map) => {
                let replaced = map.insert(key, value);
                if map.len() > MANY {
                    let entries = std::mem::take(map).into_iter();
                    *self = Self::Many(Ordered::from_sorted(entries));
                }
                replaced
            }
            Self::Many(chunks) => chunks.insert(key, value),
        }
    }

    /// Takes the entry under `key` out.
    pub(in super::super) fn remove(&mut self, key: &K) -> Option<V> {
        match self {
            Self::Few(map) => map.remove(key),
            Self::Many(chunks) => {
                let removed = chunks.remove(key);
                if chunks.len() < FEW {
                    let entries = std::mem::take(chunks).into_entries();
                    *self = Self::Few(entries.collect());
                }
                removed
            }
        }
    }

    pub(in super::super) fn len(&self) -> usize {
        match self {
            Self::Few(map) => map.len(),
            Self::Many(chunks) => chunks.len(),
        }
    }

    pub(in super::super) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Fills its chunks after a restore added members out of order.
    pub(in super::super) fn pack(&mut self) {
        if let Self::Many(chunks) = self {
            chunks.pack();
        }
    }

    pub(in super::super) fn iter(&self) -> impl DoubleEndedIterator<Item = (&K, &V)> {
        match self {
            Self::Few(map) => Walk::Few(map.iter()),
            Self::Many(chunks) => Walk::Many(chunks.iter()),
        }
    }

    pub(in super::super) fn range<R: RangeBounds<K>>(
        &self,
        range: R,
    ) -> impl DoubleEndedIterator<Item = (&K, &V)> {
        match self {
            Self::Few(map) => Walk::Few(map.range(range)),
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
                if set.len() > MANY {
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
                if chunks.len() < FEW {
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
