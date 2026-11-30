//! The records table (ADR-025): every Flow's slot by key, in two hash maps,
//! one of the Flows only in memory, each a box, and one of those with a
//! stub on disk. A snapshot walks the Flows in memory without visiting
//! every finished one, and a command finds its Flow in the smaller map.

#[cfg(test)]
mod tests;

use std::borrow::Borrow;
use std::hash::Hash;

use super::cold::{Slot, Stub};
use super::{Entry, Key, Map};

/// A slot found by key: in memory only, or with a stub.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Found<H, S> {
    Hot(H),
    Stubbed(S),
}

/// Slots in memory only (`H`) apart from those with a stub (`S`), by key.
pub(super) struct Records<H, S> {
    hot: Map<Key, H>,
    stubbed: Map<Key, S>,
}

impl<H, S> Default for Records<H, S> {
    fn default() -> Self {
        Self {
            hot: Map::default(),
            stubbed: Map::default(),
        }
    }
}

impl<H, S> Records<H, S> {
    pub(super) fn find<Q>(&self, key: &Q) -> Option<Found<&H, &S>>
    where
        Key: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        match self.hot.get(key) {
            Some(hot) => Some(Found::Hot(hot)),
            None => self.stubbed.get(key).map(Found::Stubbed),
        }
    }

    pub(super) fn find_mut<Q>(&mut self, key: &Q) -> Option<Found<&mut H, &mut S>>
    where
        Key: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        match self.hot.get_mut(key) {
            Some(hot) => Some(Found::Hot(hot)),
            None => self.stubbed.get_mut(key).map(Found::Stubbed),
        }
    }

    pub(super) fn find_key_value<Q>(&self, key: &Q) -> Option<(&Key, Found<&H, &S>)>
    where
        Key: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        match self.hot.get_key_value(key) {
            Some((stored, hot)) => Some((stored, Found::Hot(hot))),
            None => self
                .stubbed
                .get_key_value(key)
                .map(|(stored, stubbed)| (stored, Found::Stubbed(stubbed))),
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
        match self.hot.remove_entry(key) {
            Some((stored, hot)) => Some((stored, Found::Hot(hot))),
            None => self
                .stubbed
                .remove_entry(key)
                .map(|(stored, stubbed)| (stored, Found::Stubbed(stubbed))),
        }
    }

    /// Stores a slot only in memory under `key`. A Flow comes back into
    /// memory only once taken out of its slot ([`Self::take`]), so this
    /// does not look among the stubs.
    pub(super) fn put_hot(&mut self, key: Key, hot: H) {
        self.hot.insert(key, hot);
    }

    /// Stores a slot with a stub under `key`, which leaves memory only.
    pub(super) fn put_stubbed(&mut self, key: Key, stubbed: S) {
        self.hot.remove(&key);
        self.stubbed.insert(key, stubbed);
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

    /// The slots with a stub.
    pub(super) fn stubbed(&self) -> impl Iterator<Item = (&Key, &S)> {
        self.stubbed.iter()
    }

    /// [`Self::stubbed`], to change what they hold.
    pub(super) fn stubbed_mut(&mut self) -> impl Iterator<Item = &mut S> {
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

/// A Flow with a stub: loaded from its cold file for this round and
/// unchanged, or on disk.
pub(super) enum Stubbed {
    Warm(Box<Entry>, Stub),
    Cold(Stub),
}

/// A shard's records table.
pub(super) type Table = Records<Box<Entry>, Stubbed>;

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

impl<'a> From<Found<&'a Box<Entry>, &'a Stubbed>> for Placed<'a> {
    fn from(found: Found<&'a Box<Entry>, &'a Stubbed>) -> Self {
        match found {
            Found::Hot(entry) => Self::Hot(entry),
            Found::Stubbed(Stubbed::Warm(entry, stub)) => Self::Warm(entry, stub),
            Found::Stubbed(Stubbed::Cold(stub)) => Self::Cold(stub),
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
            Found::Stubbed(Stubbed::Warm(entry, stub)) => PlacedMut::Warm(entry, stub),
            Found::Stubbed(Stubbed::Cold(stub)) => PlacedMut::Cold(stub),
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
            Found::Stubbed(Stubbed::Warm(entry, stub)) => Slot::Warm(entry, stub),
            Found::Stubbed(Stubbed::Cold(stub)) => Slot::Cold(stub),
        };
        Some((stored, slot))
    }

    /// Stores `slot` under `key` in the map of its kind; see
    /// [`Records::put_hot`].
    pub(super) fn insert(&mut self, key: Key, slot: Slot) {
        match slot {
            Slot::Hot(entry) => self.put_hot(key, entry),
            Slot::Warm(entry, stub) => self.put_stubbed(key, Stubbed::Warm(entry, stub)),
            Slot::Cold(stub) => self.put_stubbed(key, Stubbed::Cold(stub)),
        }
    }

    /// The Flows only in memory.
    pub(super) fn in_memory(&self) -> impl Iterator<Item = (&Key, &Entry)> {
        self.hot().map(|(key, entry)| (key, &**entry))
    }

    /// The stubs, of Flows loaded for this round or not.
    pub(super) fn stubs(&self) -> impl Iterator<Item = (&Key, &Stub)> {
        self.stubbed().map(|(key, stubbed)| match stubbed {
            Stubbed::Warm(_, stub) | Stubbed::Cold(stub) => (key, stub),
        })
    }

    /// [`Self::stubs`], to change them.
    pub(super) fn stubs_mut(&mut self) -> impl Iterator<Item = &mut Stub> {
        self.stubbed_mut().map(|stubbed| match stubbed {
            Stubbed::Warm(_, stub) | Stubbed::Cold(stub) => stub,
        })
    }
}
