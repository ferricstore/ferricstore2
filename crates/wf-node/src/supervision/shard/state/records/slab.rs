//! Shard-local slab for hot Flow entries (ADR-025/026), in blocks (ADR-054):
//! avoids per-Flow `Box<Entry>` heap allocations and frees by reusing slots in
//! LIFO order, and compacts holes on snapshot/export, and while the shard
//! idles (`ShardState::upkeep`), so bursts never leak memory.

mod blocks;
#[cfg(test)]
mod tests;

use blocks::Blocks;

/// Slots a slab may reserve per live entry before it counts as sparse.
const SPARSE_RATIO: usize = 4;

/// Index of a hot Flow inside its shard's [`Slab`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(in super::super) struct SlotId(u32);

impl SlotId {
    #[inline]
    pub(super) fn index(self) -> Option<usize> {
        usize::try_from(self.0).ok()
    }
}

/// Live hot entries with a LIFO free-list of reclaimed slot indices.
pub(super) struct Slab<T> {
    slots: Blocks<Option<T>>,
    free: Vec<u32>,
    len: usize,
}

impl<T> Default for Slab<T> {
    fn default() -> Self {
        Self {
            slots: Blocks::default(),
            free: Vec::new(),
            len: 0,
        }
    }
}

impl<T> Slab<T> {
    #[inline]
    pub(super) const fn len(&self) -> usize {
        self.len
    }

    #[cfg(test)]
    pub(super) fn capacity(&self) -> usize {
        self.slots.capacity()
    }

    #[cfg(test)]
    pub(super) fn free_len(&self) -> usize {
        self.free.len()
    }

    #[inline]
    pub(super) fn get(&self, id: SlotId) -> Option<&T> {
        self.slots.get(id.index()?)?.as_ref()
    }

    #[inline]
    pub(super) fn get_mut(&mut self, id: SlotId) -> Option<&mut T> {
        self.slots.get_mut(id.index()?)?.as_mut()
    }

    /// Inserts `make()` into a recycled free slot when available, else
    /// appends, constructing the value directly in its destination slot.
    #[inline]
    pub(super) fn insert_with(&mut self, make: impl FnOnce() -> T) -> SlotId {
        while let Some(raw) = self.free.pop() {
            if let Some(slot) = usize::try_from(raw)
                .ok()
                .and_then(|idx| self.slots.get_mut(idx))
                && slot.is_none()
            {
                *slot = Some(make());
                self.len = self.len.saturating_add(1);
                return SlotId(raw);
            }
        }
        let raw = u32::try_from(self.slots.len()).unwrap_or(u32::MAX);
        self.slots.push(Some(make()));
        self.len = self.len.saturating_add(1);
        SlotId(raw)
    }

    /// Inserts `value` into a recycled free slot when available, else appends.
    #[inline]
    pub(super) fn insert(&mut self, value: T) -> SlotId {
        self.insert_with(|| value)
    }

    /// Replaces an existing occupied slot in place.
    pub(super) fn replace(&mut self, id: SlotId, value: T) -> Option<T> {
        self.slots.get_mut(id.index()?)?.replace(value)
    }

    /// Removes and returns the value at `id`, pushing `id` to the LIFO
    /// free-list for immediate reuse.
    #[inline]
    pub(super) fn remove(&mut self, id: SlotId) -> Option<T> {
        let value = self.slots.get_mut(id.index()?)?.take()?;
        self.len = self.len.saturating_sub(1);
        self.free.push(id.0);
        Some(value)
    }

    /// Drops the value at `id` in place without moving it onto the stack,
    /// pushing `id` to the LIFO free-list for immediate reuse.
    #[inline]
    pub(super) fn discard(&mut self, id: SlotId) -> bool {
        let Some(slot) = id.index().and_then(|idx| self.slots.get_mut(idx)) else {
            return false;
        };
        if slot.is_none() {
            return false;
        }
        *slot = None;
        self.len = self.len.saturating_sub(1);
        self.free.push(id.0);
        true
    }

    /// Whether the slab reserves more than [`SPARSE_RATIO`] slots per live
    /// entry, with at least `floor` slots reserved. It reads the capacity, not
    /// `slots.len()`: what a slab of one block reserves stays when
    /// [`Self::trim_trailing`] pops its vacant tail slots. From a floor of 64
    /// slots up, [`Self::compact_with`] then always runs (its own guard is
    /// `capacity / 4 > len.max(16)`; upkeep's floor is 4,096): it frees the
    /// blocks past the live entries, or shrinks the only one to under half,
    /// which is what lets an allocator move it and free the old one.
    pub(super) fn is_sparse(&self, floor: usize) -> bool {
        let capacity = self.slots.capacity();
        capacity >= floor && capacity / SPARSE_RATIO > self.len.max(16)
    }

    /// Iterates live values sequentially in slab order.
    pub(super) fn iter(&self) -> impl Iterator<Item = &T> {
        self.slots.iter().filter_map(Option::as_ref)
    }

    /// Pops trailing vacant slots without relocating any live `SlotId`, and
    /// shrinks `slots` / `free` capacity when heavily oversized.
    pub(super) fn trim_trailing(&mut self) {
        let before = self.slots.len();
        while self.slots.last().is_some_and(Option::is_none) {
            self.slots.pop();
        }
        let after = self.slots.len();
        if after < before {
            let bound = u32::try_from(after).unwrap_or(u32::MAX);
            self.free.retain(|&raw| raw < bound);
        }
        if self.slots.capacity() / 4 > after.max(16) {
            self.slots.shrink_to(after.saturating_mul(2));
        }
        if self.free.capacity() / 4 > self.free.len().max(16) {
            self.free.shrink_to(self.free.len().saturating_mul(2));
        }
    }

    /// Compacts live entries from the tail into lower vacant holes when the
    /// slab is sparse after a burst, notifying `on_move(old_id, new_id, &val)`
    /// for each relocated entry, then frees trailing capacity and `free`.
    pub(super) fn compact_with(&mut self, mut on_move: impl FnMut(SlotId, SlotId, &T)) {
        let sparse = self.slots.capacity() / 4 > self.len.max(16)
            || self.slots.len() > self.len.saturating_mul(2).max(32);
        if !sparse {
            return;
        }
        while self.slots.last().is_some_and(Option::is_none) {
            self.slots.pop();
        }
        let mut write = 0_usize;
        while write < self.slots.len() {
            if self.slots.get(write).is_some_and(Option::is_some) {
                write = write.saturating_add(1);
                continue;
            }
            while self.slots.last().is_some_and(Option::is_none) {
                self.slots.pop();
            }
            if write >= self.slots.len() {
                break;
            }
            let old_idx = self.slots.len().saturating_sub(1);
            if let Some(Some(value)) = self.slots.pop()
                && let Some(dest) = self.slots.get_mut(write)
            {
                let placed = dest.insert(value);
                let old_id = SlotId(u32::try_from(old_idx).unwrap_or(u32::MAX));
                let new_id = SlotId(u32::try_from(write).unwrap_or(u32::MAX));
                on_move(old_id, new_id, placed);
                write = write.saturating_add(1);
            }
        }
        self.free.clear();
        self.free.shrink_to_fit();
        self.slots.shrink_to(self.len.saturating_mul(2));
    }
}
