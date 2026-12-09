//! The records table (ADR-025): every Flow's slot by key, in two hash maps,
//! one of the Flows only in memory, each a box, and one of the stubs of
//! those on disk. A snapshot walks the Flows in memory without visiting
//! every finished one, and a command finds its Flow in the smaller map. A
//! Flow on disk loaded for a round keeps its record in a third, small map
//! beside its stub (ADR-026), so a stub's bucket holds no room for one.

#[cfg(test)]
mod tests;

use std::borrow::Borrow;
use std::hash::Hash;

use super::cold::{Slot, Stub};
use super::key::{KeyLookup, KeyRef};
use super::{Entry, Key, Map};
use wf_application::commands::queue::Partition;

/// A slot found by key: in memory only, loaded beside its stub for this
/// round, or a stub.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Found<H, S> {
    Hot(H),
    Warm(H, S),
    Stubbed(S),
}

/// Slots in memory only (`H`) apart from stubs (`S`), by key, and the
/// records of stubbed Flows loaded for this round.
pub(super) struct Records<H, S> {
    hot: Map<Key, H>,
    stubbed: Map<Key, S>,
    warm: Map<Key, H>,
}

impl<H, S> Default for Records<H, S> {
    fn default() -> Self {
        Self {
            hot: Map::default(),
            stubbed: Map::default(),
            warm: Map::default(),
        }
    }
}

impl<H, S> Records<H, S> {
    pub(super) fn find<Q>(&self, key: &Q) -> Option<Found<&H, &S>>
    where
        Key: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        if let Some(hot) = self.hot.get(key) {
            return Some(Found::Hot(hot));
        }
        let stub = self.stubbed.get(key)?;
        Some(match self.loaded(key) {
            Some(warm) => Found::Warm(warm, stub),
            None => Found::Stubbed(stub),
        })
    }

    pub(super) fn find_mut<Q>(&mut self, key: &Q) -> Option<Found<&mut H, &mut S>>
    where
        Key: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        if let Some(hot) = self.hot.get_mut(key) {
            return Some(Found::Hot(hot));
        }
        let stub = self.stubbed.get_mut(key)?;
        let warm = if self.warm.is_empty() {
            None
        } else {
            self.warm.get_mut(key)
        };
        Some(match warm {
            Some(warm) => Found::Warm(warm, stub),
            None => Found::Stubbed(stub),
        })
    }

    pub(super) fn find_key_value<Q>(&self, key: &Q) -> Option<(&Key, Found<&H, &S>)>
    where
        Key: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        if let Some((stored, hot)) = self.hot.get_key_value(key) {
            return Some((stored, Found::Hot(hot)));
        }
        let (stored, stub) = self.stubbed.get_key_value(key)?;
        Some(match self.loaded(key) {
            Some(warm) => (stored, Found::Warm(warm, stub)),
            None => (stored, Found::Stubbed(stub)),
        })
    }

    /// The record loaded for this round under `key`; most rounds load
    /// none, so the map is not probed then.
    fn loaded<Q>(&self, key: &Q) -> Option<&H>
    where
        Key: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        if self.warm.is_empty() {
            None
        } else {
            self.warm.get(key)
        }
    }

    pub(super) fn contains_key<Q>(&self, key: &Q) -> bool
    where
        Key: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.hot.contains_key(key) || self.stubbed.contains_key(key)
    }

    /// Takes the slot under `key` out.
    pub(super) fn take<Q>(&mut self, key: &Q) -> Option<(Key, Found<H, S>)>
    where
        Key: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        if let Some((stored, hot)) = self.hot.remove_entry(key) {
            return Some((stored, Found::Hot(hot)));
        }
        let (stored, stub) = self.stubbed.remove_entry(key)?;
        Some(match self.unload(key) {
            Some(warm) => (stored, Found::Warm(warm, stub)),
            None => (stored, Found::Stubbed(stub)),
        })
    }

    fn unload<Q>(&mut self, key: &Q) -> Option<H>
    where
        Key: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        if self.warm.is_empty() {
            None
        } else {
            self.warm.remove(key)
        }
    }

    /// Stores a slot only in memory under `key`. A Flow comes back into
    /// memory only once taken out of its slot ([`Self::take`]), so this
    /// does not look among the stubs.
    pub(super) fn put_hot(&mut self, key: Key, hot: H) {
        self.hot.insert(key, hot);
    }

    /// Mutable borrow of a hot slot by borrowed `(partition, id)` without
    /// allocating a `Key` or probing stubs.
    pub(super) fn hot_mut_ref(&mut self, partition: &Partition, id: &[u8]) -> Option<&mut H> {
        let lookup = KeyRef(partition, id);
        self.hot.get_mut(&lookup as &dyn KeyLookup)
    }

    /// Mutable borrow of a hot slot by `&Key` without probing stubs.
    pub(super) fn hot_mut_key(&mut self, key: &Key) -> Option<&mut H> {
        self.hot.get_mut(key)
    }

    /// Whether a stub exists for `(partition, id)`; fast-returns `false` when
    /// no stubs are held.
    pub(super) fn has_stub_ref(&self, partition: &Partition, id: &[u8]) -> bool {
        if self.stubbed.is_empty() {
            return false;
        }
        let lookup = KeyRef(partition, id);
        self.stubbed.contains_key(&lookup as &dyn KeyLookup)
    }

    /// Inserts a hot slot only when `key` is absent, in a single map lookup.
    pub(super) fn try_insert_hot(&mut self, key: Key, hot: H) -> Result<&mut H, H> {
        use std::collections::hash_map::Entry as MapEntry;
        match self.hot.entry(key) {
            MapEntry::Occupied(_) => Err(hot),
            MapEntry::Vacant(vacant) => Ok(vacant.insert(hot)),
        }
    }

    /// Demotes a hot entry to a stub in one `hot` map lookup (avoiding
    /// `get` + `remove`): calls `make_stub` with the hot value; if `Some`,
    /// removes it from `hot` and stores the stub in `stubbed`.
    pub(super) fn demote_if(&mut self, key: Key, make_stub: impl FnOnce(&H) -> Option<S>) -> bool {
        use std::collections::hash_map::Entry as MapEntry;
        match self.hot.entry(key) {
            MapEntry::Occupied(occupied) => {
                let Some(stub) = make_stub(occupied.get()) else {
                    return false;
                };
                let (stored, _) = occupied.remove_entry();
                self.unload(&stored);
                self.stubbed.insert(stored, stub);
                true
            }
            MapEntry::Vacant(_) => false,
        }
    }

    /// Stores a stub under `key`, which leaves memory only, and drops a
    /// record loaded for this round.
    pub(super) fn put_stubbed(&mut self, key: Key, stub: S) {
        self.hot.remove(&key);
        self.unload(&key);
        self.stubbed.insert(key, stub);
    }

    /// Keeps the record of the stub under `key`, loaded for this round.
    pub(super) fn put_warm(&mut self, key: Key, warm: H) {
        self.warm.insert(key, warm);
    }

    /// Drops the records loaded for this round, which leaves their stubs.
    pub(super) fn unwarm(&mut self) {
        self.warm.clear();
    }

    pub(super) fn len(&self) -> usize {
        self.hot.len().saturating_add(self.stubbed.len())
    }

    pub(super) fn keys(&self) -> impl Iterator<Item = &Key> {
        self.hot.keys().chain(self.stubbed.keys())
    }

    /// The slots only in memory.
    pub(super) fn hot(&self) -> impl Iterator<Item = (&Key, &H)> {
        self.hot.iter()
    }

    /// The stubs, of Flows loaded for this round or not.
    pub(super) fn stubs(&self) -> impl Iterator<Item = (&Key, &S)> {
        self.stubbed.iter()
    }

    /// [`Self::stubs`], to change them.
    pub(super) fn stubs_mut(&mut self) -> impl Iterator<Item = &mut S> {
        self.stubbed.values_mut()
    }

    /// Gives back the memory of the map of Flows in memory once far fewer
    /// are in it than it has room for, as after a burst that finished: a
    /// walk of it costs its room, not its Flows.
    pub(super) fn shrink(&mut self) {
        let len = self.hot.len();
        if self.hot.capacity() / 4 > len.max(16) {
            self.hot.shrink_to(len.saturating_mul(2));
        }
    }

    #[cfg(test)]
    fn hot_capacity(&self) -> usize {
        self.hot.capacity()
    }
}

/// A shard's records table.
pub(super) type Table = Records<Box<Entry>, Stub>;

/// A Flow's slot, borrowed.
pub(super) enum Placed<'a> {
    Hot(&'a Entry),
    Warm(&'a Entry, &'a Stub),
    Cold(&'a Stub),
}

/// [`Placed`], to change what it holds; a slot changes kind only through
/// [`Table::insert`].
pub(super) enum PlacedMut<'a> {
    Hot(&'a mut Entry),
    Warm(&'a mut Entry, &'a mut Stub),
    Cold(&'a mut Stub),
}

impl<'a> From<Found<&'a Box<Entry>, &'a Stub>> for Placed<'a> {
    fn from(found: Found<&'a Box<Entry>, &'a Stub>) -> Self {
        match found {
            Found::Hot(entry) => Self::Hot(entry),
            Found::Warm(entry, stub) => Self::Warm(entry, stub),
            Found::Stubbed(stub) => Self::Cold(stub),
        }
    }
}

impl Table {
    pub(super) fn get<Q>(&self, key: &Q) -> Option<Placed<'_>>
    where
        Key: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.find(key).map(Placed::from)
    }

    pub(super) fn get_mut<Q>(&mut self, key: &Q) -> Option<PlacedMut<'_>>
    where
        Key: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        Some(match self.find_mut(key)? {
            Found::Hot(entry) => PlacedMut::Hot(entry),
            Found::Warm(entry, stub) => PlacedMut::Warm(entry, stub),
            Found::Stubbed(stub) => PlacedMut::Cold(stub),
        })
    }

    pub(super) fn get_key_value<Q>(&self, key: &Q) -> Option<(&Key, Placed<'_>)>
    where
        Key: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.find_key_value(key)
            .map(|(stored, found)| (stored, Placed::from(found)))
    }

    pub(super) fn remove_entry<Q>(&mut self, key: &Q) -> Option<(Key, Slot)>
    where
        Key: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let (stored, found) = self.take(key)?;
        let slot = match found {
            Found::Hot(entry) => Slot::Hot(entry),
            Found::Warm(entry, stub) => Slot::Warm(entry, stub),
            Found::Stubbed(stub) => Slot::Cold(stub),
        };
        Some((stored, slot))
    }

    /// Stores `slot` under `key` in the map of its kind; see
    /// [`Records::put_hot`].
    pub(super) fn insert(&mut self, key: Key, slot: Slot) {
        match slot {
            Slot::Hot(entry) => self.put_hot(key, entry),
            Slot::Warm(entry, stub) => {
                self.put_stubbed(key.clone(), stub);
                self.put_warm(key, entry);
            }
            Slot::Cold(stub) => self.put_stubbed(key, stub),
        }
    }

    /// The Flows only in memory.
    pub(super) fn in_memory(&self) -> impl Iterator<Item = (&Key, &Entry)> {
        self.hot().map(|(key, entry)| (key, &**entry))
    }
}
