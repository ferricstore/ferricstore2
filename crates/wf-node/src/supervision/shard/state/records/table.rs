//! Shard-specific typed wrappers around [`Records`] (`Table`, `Placed`,
//! `PlacedMut`).

use super::super::cold::{Slot, Stub};
use super::super::key::KeyLookup;
use super::super::{Entry, Key};
use super::{Found, Records, SlotId};

/// Slots per stub above which the map of stubs is worth shrinking (as the
/// slab's own ratio).
const STUBS_SPARSE_RATIO: usize = 4;

/// A shard's records table: hot Flows live inline in the slab, stubs in
/// `stubbed`.
pub(in super::super) type Table = Records<Entry, Stub>;

/// A Flow's slot, borrowed.
pub(in super::super) enum Placed<'a> {
    Hot(&'a Entry),
    Warm(&'a Entry),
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
            Found::Warm(entry, _) => Self::Warm(entry),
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
        if !self.warm.is_empty()
            && let Some(warm) = self.warm.get(key)
        {
            return Some(Placed::Warm(warm));
        }
        self.stubbed.get(key).map(Placed::Cold)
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

impl<H, S> Records<H, S> {
    #[inline]
    pub(super) fn note_hot_cap(&mut self) {
        self.hot_peak_cap = self.hot_peak_cap.max(self.hot.capacity());
    }

    #[inline]
    pub(super) fn note_stub_cap(&mut self) {
        self.stubbed_peak_cap = self.stubbed_peak_cap.max(self.stubbed.capacity());
    }

    /// Whether the hot slab holds more than four slots per live Flow and at
    /// least `floor` slots, so compacting it gives memory back (see
    /// `Slab::is_sparse`). Generic so the table's unit tests can ask it too.
    pub(in super::super) fn slab_sparse(&self, floor: usize) -> bool {
        self.slab.is_sparse(floor)
    }

    /// Whether the map of stubs holds more than four slots per stub (sixteen
    /// at least) and at least `floor` slots, so shrinking it gives memory
    /// back: expiry removes stubs but leaves tombstones that depress
    /// `HashMap::capacity()` even while the backing table stays large, so
    /// we track the peak capacity since the last shrink.
    pub(in super::super) fn stubs_sparse(&self, floor: usize) -> bool {
        let capacity = self.stubbed.capacity().max(self.stubbed_peak_cap);
        capacity >= floor && capacity / STUBS_SPARSE_RATIO > self.stubbed.len().max(16)
    }

    /// Gives back the room of the map of stubs when it holds more than four
    /// slots per stub (sixteen at least): the same rule as the hot map, so a
    /// shrink moves the table to under half its size, which is what lets an
    /// allocator free the old one.
    pub(in super::super) fn shrink_stubs(&mut self) {
        let len = self.stubbed.len();
        let capacity = self.stubbed.capacity().max(self.stubbed_peak_cap);
        if capacity / STUBS_SPARSE_RATIO > len.max(16) {
            self.stubbed.shrink_to(len.saturating_mul(2));
            self.stubbed_peak_cap = self.stubbed.capacity();
        }
    }

    /// Shrinks the hot key map and trims trailing vacant slab slots without
    /// relocating any live [`SlotId`] or touching `stubbed`.
    pub(in super::super) fn shrink_hot(&mut self) {
        let len = self.hot.len();
        let capacity = self.hot.capacity().max(self.hot_peak_cap);
        if capacity / STUBS_SPARSE_RATIO > len.max(16) {
            self.hot.shrink_to(len.saturating_mul(2));
            self.hot_peak_cap = self.hot.capacity();
        }
        self.slab.trim_trailing();
    }

    /// Shrinks both hot and stub maps and trims trailing vacant slab slots.
    pub(in super::super) fn shrink(&mut self) {
        self.shrink_hot();
        self.shrink_stubs();
    }

    /// Compacts sparse hot slab storage after a burst, updating `hot` and
    /// notifying `on_relocate(old_slot, new_slot, value)` for every moved
    /// entry so external [`SlotId`] indexes stay exact. Does not shrink
    /// `stubbed` so upkeep's stub cooldown remains independent.
    pub(in super::super) fn compact(&mut self, mut on_relocate: impl FnMut(SlotId, SlotId, &H)) {
        let hot = &mut self.hot;
        self.slab.compact_with(|old_slot, new_slot, (key, value)| {
            if let Some(stored) = hot.get_mut(key) {
                *stored = new_slot;
            }
            on_relocate(old_slot, new_slot, value);
        });
        self.shrink_hot();
    }

    /// Slots the map of stubs reserves.
    #[cfg(test)]
    pub(in super::super) fn stub_capacity(&self) -> usize {
        self.stubbed.capacity()
    }
}
