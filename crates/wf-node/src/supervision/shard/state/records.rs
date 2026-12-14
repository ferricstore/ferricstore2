//! The records table (ADR-025): every Flow's slot by key, in two hash maps,
//! one mapping hot Flows into a contiguous shard-local [`Slab`], and one
//! holding the stubs of Flows on disk. A snapshot walks the Flows in memory
//! sequentially without visiting finished ones, and claims index the slab by
//! `Copy` [`SlotId`] with zero hash probes. A Flow on disk loaded for a round
//! keeps its record in a third, small map beside its stub (ADR-026).

mod slab;
mod table;
#[cfg(test)]
mod tests;

pub(super) use slab::SlotId;
pub(super) use table::{Placed, PlacedMut, Table};

use super::Key;
use super::key::{KeyLookup, KeyMap, KeyRef};
use slab::Slab;
use wf_application::commands::queue::Partition;

/// A slot found by key: in memory only, loaded beside its stub for this
/// round, or a stub.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Found<H, S> {
    Hot(H),
    Warm(H, S),
    Stubbed(S),
}

/// Slots in memory only (`H`, stored inline in a contiguous [`Slab`]) apart
/// from stubs (`S`), by key, and the records of stubbed Flows loaded for this
/// round. Uses [`KeyMap`] with [`Key`]'s precomputed randomly-seeded hash so
/// lookups and rehashes do zero byte hashing.
pub(super) struct Records<H, S> {
    hot: KeyMap<SlotId>,
    slab: Slab<(Key, H)>,
    stubbed: KeyMap<S>,
    warm: KeyMap<Box<H>>,
}

impl<H, S> Default for Records<H, S> {
    fn default() -> Self {
        Self {
            hot: KeyMap::default(),
            slab: Slab::default(),
            stubbed: KeyMap::default(),
            warm: KeyMap::default(),
        }
    }
}

impl<H, S> Records<H, S> {
    pub(super) fn find<Q: KeyLookup>(&self, key: &Q) -> Option<Found<&H, &S>> {
        let lookup: &dyn KeyLookup = key;
        if let Some(&slot) = self.hot.get(lookup) {
            return self.slab.get(slot).map(|(_, hot)| Found::Hot(hot));
        }
        if self.stubbed.is_empty() {
            return None;
        }
        let stub = self.stubbed.get(lookup)?;
        Some(match self.loaded(lookup) {
            Some(warm) => Found::Warm(warm, stub),
            None => Found::Stubbed(stub),
        })
    }

    pub(super) fn find_mut<Q: KeyLookup>(&mut self, key: &Q) -> Option<Found<&mut H, &mut S>> {
        let lookup: &dyn KeyLookup = key;
        if let Some(&slot) = self.hot.get(lookup) {
            return self.slab.get_mut(slot).map(|(_, hot)| Found::Hot(hot));
        }
        if self.stubbed.is_empty() {
            return None;
        }
        let stub = self.stubbed.get_mut(lookup)?;
        let warm = if self.warm.is_empty() {
            None
        } else {
            self.warm.get_mut(lookup).map(Box::as_mut)
        };
        Some(match warm {
            Some(warm) => Found::Warm(warm, stub),
            None => Found::Stubbed(stub),
        })
    }

    pub(super) fn find_key_value<Q: KeyLookup>(&self, key: &Q) -> Option<(&Key, Found<&H, &S>)> {
        let lookup: &dyn KeyLookup = key;
        if let Some(&slot) = self.hot.get(lookup) {
            return self
                .slab
                .get(slot)
                .map(|(stored, hot)| (stored, Found::Hot(hot)));
        }
        if self.stubbed.is_empty() {
            return None;
        }
        let (stored, stub) = self.stubbed.get_key_value(lookup)?;
        Some(match self.loaded(stored) {
            Some(warm) => (stored, Found::Warm(warm, stub)),
            None => (stored, Found::Stubbed(stub)),
        })
    }

    /// The record loaded for this round under `key`; most rounds load
    /// none, so the map is not probed then.
    fn loaded(&self, key: &dyn KeyLookup) -> Option<&H> {
        if self.warm.is_empty() {
            None
        } else {
            self.warm.get(key).map(Box::as_ref)
        }
    }

    pub(super) fn contains_key<Q: KeyLookup>(&self, key: &Q) -> bool {
        let lookup: &dyn KeyLookup = key;
        self.hot.contains_key(lookup)
            || (!self.stubbed.is_empty() && self.stubbed.contains_key(lookup))
    }

    /// Removes the slot under `key`, dispatching its kind without building a
    /// large owned enum.
    pub(super) fn take_with<R, Q: KeyLookup>(
        &mut self,
        key: &Q,
        on_hot: impl FnOnce(SlotId, H) -> R,
        on_warm: impl FnOnce(Box<H>, S) -> R,
        on_cold: impl FnOnce(S) -> R,
    ) -> Option<(Key, R)> {
        let lookup: &dyn KeyLookup = key;
        if let Some((stored, slot)) = self.hot.remove_entry(lookup) {
            let (_, hot) = self.slab.remove(slot)?;
            return Some((stored, on_hot(slot, hot)));
        }
        if self.stubbed.is_empty() {
            return None;
        }
        let (stored, stub) = self.stubbed.remove_entry(lookup)?;
        Some(match self.unload(&stored) {
            Some(warm) => (stored, on_warm(warm, stub)),
            None => (stored, on_cold(stub)),
        })
    }

    #[cfg(test)]
    pub(super) fn take<Q: KeyLookup>(&mut self, key: &Q) -> Option<(Key, Found<H, S>)> {
        self.take_with(
            key,
            |_, hot| Found::Hot(hot),
            |warm, stub| Found::Warm(*warm, stub),
            Found::Stubbed,
        )
    }

    fn unload(&mut self, key: &Key) -> Option<Box<H>> {
        if self.warm.is_empty() {
            None
        } else {
            self.warm.remove(key)
        }
    }

    /// Stores a slot only in memory under `key`, returning its [`SlotId`].
    pub(super) fn put_hot(&mut self, key: Key, hot: H) -> SlotId {
        use std::collections::hash_map::Entry as MapEntry;
        match self.hot.entry(key) {
            MapEntry::Occupied(occupied) => {
                let slot = *occupied.get();
                let stored = occupied.key().clone();
                let _ = self.slab.replace(slot, (stored, hot));
                slot
            }
            MapEntry::Vacant(vacant) => {
                let slot = self.slab.insert((vacant.key().clone(), hot));
                vacant.insert(slot);
                slot
            }
        }
    }

    /// Direct O(1) borrow of a hot slab entry by [`SlotId`].
    #[inline]
    pub(super) fn slot(&self, id: SlotId) -> Option<&H> {
        self.slab.get(id).map(|(_, hot)| hot)
    }

    /// Direct O(1) mutable borrow of a hot slab entry by [`SlotId`].
    #[inline]
    pub(super) fn slot_mut(&mut self, id: SlotId) -> Option<&mut H> {
        self.slab.get_mut(id).map(|(_, hot)| hot)
    }

    /// Direct O(1) borrow of a hot slab `(Key, Entry)` pair by [`SlotId`].
    #[inline]
    pub(super) fn slot_kv(&self, id: SlotId) -> Option<(&Key, &H)> {
        self.slab.get(id).map(|(key, hot)| (key, hot))
    }

    /// Direct O(1) mutable borrow of a hot slab `(Key, Entry)` pair by [`SlotId`].
    #[inline]
    pub(super) fn slot_kv_mut(&mut self, id: SlotId) -> Option<(&Key, &mut H)> {
        self.slab.get_mut(id).map(|(key, hot)| (&*key, hot))
    }

    /// Looks up the [`SlotId`] of a hot Flow by `&Key`.
    #[inline]
    pub(super) fn hot_slot_key(&self, key: &Key) -> Option<SlotId> {
        self.hot.get(key).copied()
    }

    /// Mutable borrow of a hot slot and its [`SlotId`] and stored [`Key`] by
    /// borrowed `(partition, id)` without allocating a `Key` or probing stubs.
    #[inline]
    pub(super) fn hot_slot_kv_mut_ref(
        &mut self,
        partition: &Partition,
        id: &[u8],
    ) -> Option<(SlotId, &Key, &mut H)> {
        let lookup = KeyRef::new(partition, id);
        let slot = *self.hot.get(&lookup as &dyn KeyLookup)?;
        let (key, hot) = self.slab.get_mut(slot)?;
        Some((slot, key, hot))
    }

    /// Shared borrow of a hot slot by `&Key` with zero byte hashing or vtable.
    #[inline]
    pub(super) fn hot_key(&self, key: &Key) -> Option<&H> {
        let slot = *self.hot.get(key)?;
        self.slab.get(slot).map(|(_, hot)| hot)
    }

    /// Mutable borrow of a hot slot by `&Key` with zero byte hashing.
    #[inline]
    pub(super) fn hot_mut_key(&mut self, key: &Key) -> Option<&mut H> {
        let slot = *self.hot.get(key)?;
        self.slab.get_mut(slot).map(|(_, hot)| hot)
    }

    /// Whether a stub exists for `key` using its precomputed hash; fast-returns
    /// `false` when no stubs are held.
    pub(super) fn has_stub_key(&self, key: &Key) -> bool {
        !self.stubbed.is_empty() && self.stubbed.contains_key(key)
    }

    /// Whether a stub exists for `(partition, id)`; fast-returns `false` when
    /// no stubs are held.
    pub(super) fn has_stub_ref(&self, partition: &Partition, id: &[u8]) -> bool {
        if self.stubbed.is_empty() {
            return false;
        }
        let lookup = KeyRef::new(partition, id);
        self.stubbed.contains_key(&lookup as &dyn KeyLookup)
    }

    /// Inserts a hot slot constructed in place only when `key` is absent, in a
    /// single map lookup without copying `H` through intermediate stack frames.
    #[inline]
    pub(super) fn try_insert_hot_with(
        &mut self,
        key: Key,
        make: impl FnOnce() -> H,
    ) -> Option<SlotId> {
        use std::collections::hash_map::Entry as MapEntry;
        match self.hot.entry(key) {
            MapEntry::Occupied(_) => None,
            MapEntry::Vacant(vacant) => {
                let stored = vacant.key().clone();
                let slot = self.slab.insert_with(|| (stored, make()));
                vacant.insert(slot);
                Some(slot)
            }
        }
    }

    /// Pre-reserves room in `stubbed` for a batch of settled cold images.
    pub(super) fn reserve_stubs(&mut self, additional: usize) {
        self.stubbed.reserve(additional);
    }

    /// Demotes a hot entry to a stub in one `hot` map lookup (avoiding
    /// `get` + `remove`): calls `make_stub` with the hot value; if `Some`,
    /// frees its slab slot for reuse and stores the stub in `stubbed`.
    pub(super) fn demote_if(&mut self, key: Key, make_stub: impl FnOnce(&H) -> Option<S>) -> bool {
        use std::collections::hash_map::Entry as MapEntry;
        match self.hot.entry(key) {
            MapEntry::Occupied(occupied) => {
                let slot = *occupied.get();
                let Some((_, value)) = self.slab.get(slot) else {
                    return false;
                };
                let Some(stub) = make_stub(value) else {
                    return false;
                };
                let (stored, _) = occupied.remove_entry();
                let _ = self.slab.discard(slot);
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
        if let Some(slot) = self.hot.remove(&key) {
            let _ = self.slab.discard(slot);
        }
        self.unload(&key);
        self.stubbed.insert(key, stub);
    }

    /// Keeps the boxed record of the stub under `key`, loaded for this round.
    pub(super) fn put_warm_boxed(&mut self, key: Key, warm: Box<H>) {
        self.warm.insert(key, warm);
    }

    #[cfg(test)]
    pub(super) fn put_warm(&mut self, key: Key, warm: H) {
        self.put_warm_boxed(key, Box::new(warm));
    }

    /// Drops the records loaded for this round, which leaves their stubs.
    pub(super) fn unwarm(&mut self) {
        self.warm.clear();
    }

    /// Whether any stubbed Flow is currently warmed in memory.
    pub(super) fn has_warm(&self) -> bool {
        !self.warm.is_empty()
    }

    pub(super) fn len(&self) -> usize {
        self.slab.len().saturating_add(self.stubbed.len())
    }

    #[cfg(test)]
    pub(super) fn keys(&self) -> impl Iterator<Item = &Key> {
        self.hot.keys().chain(self.stubbed.keys())
    }

    /// The slots only in memory, walked sequentially in slab order.
    pub(super) fn hot(&self) -> impl Iterator<Item = (&Key, &H)> {
        self.slab.iter().map(|(key, value)| (key, value))
    }

    /// The stubs, of Flows loaded for this round or not.
    pub(super) fn stubs(&self) -> impl Iterator<Item = (&Key, &S)> {
        self.stubbed.iter()
    }

    /// [`Self::stubs`], to change them.
    pub(super) fn stubs_mut(&mut self) -> impl Iterator<Item = &mut S> {
        self.stubbed.values_mut()
    }

    /// Shrinks the hot key map and the map of stubs and trims trailing vacant
    /// slab slots without relocating any live [`SlotId`].
    pub(super) fn shrink(&mut self) {
        let len = self.hot.len();
        if self.hot.capacity() / 4 > len.max(16) {
            self.hot.shrink_to(len.saturating_mul(2));
        }
        self.slab.trim_trailing();
        self.shrink_stubs();
    }

    /// Compacts sparse hot slab storage after a burst, updating `hot` and
    /// notifying `on_relocate(old_slot, new_slot, value)` for every moved
    /// entry so external [`SlotId`] indexes stay exact.
    pub(super) fn compact(&mut self, mut on_relocate: impl FnMut(SlotId, SlotId, &H)) {
        let hot = &mut self.hot;
        self.slab.compact_with(|old_slot, new_slot, (key, value)| {
            if let Some(stored) = hot.get_mut(key) {
                *stored = new_slot;
            }
            on_relocate(old_slot, new_slot, value);
        });
        self.shrink();
    }

    #[cfg(test)]
    fn hot_capacity(&self) -> usize {
        self.hot.capacity()
    }

    #[cfg(test)]
    pub(super) fn slab_capacity(&self) -> usize {
        self.slab.capacity()
    }

    #[cfg(test)]
    pub(super) fn slab_free_len(&self) -> usize {
        self.slab.free_len()
    }
}
