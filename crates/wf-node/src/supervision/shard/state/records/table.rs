//! Shard-specific typed wrappers around [`Records`] (`Table`, `Placed`,
//! `PlacedMut`).

use super::super::cold::{Slot, Stub};
use super::super::key::KeyLookup;
use super::super::{Entry, Key};
use super::{Found, Records, SlotId};

/// A shard's records table: hot Flows live inline in the slab, stubs in
/// `stubbed`.
pub(in super::super) type Table = Records<Entry, Stub>;

/// A Flow's slot, borrowed.
pub(in super::super) enum Placed<'a> {
    Hot(&'a Entry),
    Warm(&'a Entry, &'a Stub),
    Cold(&'a Stub),
}

/// [`Placed`], to change what it holds; a slot changes kind only through
/// [`Table::insert`] or [`Records::put_hot`].
pub(in super::super) enum PlacedMut<'a> {
    Hot(&'a mut Entry),
    Warm(&'a mut Entry, &'a mut Stub),
    Cold(&'a mut Stub),
}

impl<'a> From<Found<&'a Entry, &'a Stub>> for Placed<'a> {
    fn from(found: Found<&'a Entry, &'a Stub>) -> Self {
        match found {
            Found::Hot(entry) => Self::Hot(entry),
            Found::Warm(entry, stub) => Self::Warm(entry, stub),
            Found::Stubbed(stub) => Self::Cold(stub),
        }
    }
}

impl Table {
    pub(in super::super) fn get<Q: KeyLookup>(&self, key: &Q) -> Option<Placed<'_>> {
        self.find(key).map(Placed::from)
    }

    /// Direct `&Key` lookup avoiding `&dyn KeyLookup` vtable dispatch on hot
    /// index walks.
    pub(in super::super) fn get_key(&self, key: &Key) -> Option<Placed<'_>> {
        if let Some(&slot) = self.hot.get(key) {
            return self.slab.get(slot).map(|(_, hot)| Placed::Hot(hot));
        }
        if self.stubbed.is_empty() {
            return None;
        }
        let stub = self.stubbed.get(key)?;
        let warm = if self.warm.is_empty() {
            None
        } else {
            self.warm.get(key).map(Box::as_ref)
        };
        Some(match warm {
            Some(warm) => Placed::Warm(warm, stub),
            None => Placed::Cold(stub),
        })
    }

    pub(in super::super) fn get_mut<Q: KeyLookup>(&mut self, key: &Q) -> Option<PlacedMut<'_>> {
        Some(match self.find_mut(key)? {
            Found::Hot(entry) => PlacedMut::Hot(entry),
            Found::Warm(entry, stub) => PlacedMut::Warm(entry, stub),
            Found::Stubbed(stub) => PlacedMut::Cold(stub),
        })
    }

    pub(in super::super) fn get_key_value<Q: KeyLookup>(
        &self,
        key: &Q,
    ) -> Option<(&Key, Placed<'_>)> {
        self.find_key_value(key)
            .map(|(stored, found)| (stored, Placed::from(found)))
    }

    /// Removes `key`, returning its prior [`SlotId`] when it was hot.
    pub(in super::super) fn remove_entry_with_slot<Q: KeyLookup>(
        &mut self,
        key: &Q,
    ) -> Option<(Key, Option<SlotId>, Slot)> {
        let (stored, (slot_id, slot)) = self.take_with(
            key,
            |slot_id, entry| (Some(slot_id), Slot::Hot(Box::new(entry))),
            |entry, stub| (None, Slot::Warm(entry, stub)),
            |stub| (None, Slot::Cold(stub)),
        )?;
        Some((stored, slot_id, slot))
    }

    /// Stores `slot` under `key` in the map of its kind; see
    /// [`Records::put_hot`].
    pub(in super::super) fn insert(&mut self, key: Key, slot: Slot) {
        match slot {
            Slot::Hot(entry) => {
                let _ = self.put_hot(key, *entry);
            }
            Slot::Warm(entry, stub) => {
                self.put_stubbed(key.clone(), stub);
                self.put_warm_boxed(key, entry);
            }
            Slot::Cold(stub) => self.put_stubbed(key, stub),
        }
    }

    /// The Flows only in memory.
    pub(in super::super) fn in_memory(&self) -> impl Iterator<Item = (&Key, &Entry)> {
        self.hot()
    }
}
