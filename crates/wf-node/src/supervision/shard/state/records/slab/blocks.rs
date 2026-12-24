//! A sequence kept in blocks of [`BLOCK`] slots (ADR-054). It grows by one
//! block at a time and moves nothing: one array that doubles holds three
//! times its bytes while it copies, and copies for as long as the bytes
//! take. The first block grows by doubling, so that a small one takes little.

/// Slots of a block: about 1.4 MB of Flows.
const BLOCK: usize = 4_096;

/// Values by position, in blocks that are all full but the last.
pub(super) struct Blocks<T>(Vec<Vec<T>>);

impl<T> Default for Blocks<T> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl<T> Blocks<T> {
    #[inline]
    pub(super) fn get(&self, index: usize) -> Option<&T> {
        self.0.get(index / BLOCK)?.get(index % BLOCK)
    }

    #[inline]
    pub(super) fn get_mut(&mut self, index: usize) -> Option<&mut T> {
        self.0.get_mut(index / BLOCK)?.get_mut(index % BLOCK)
    }

    pub(super) fn len(&self) -> usize {
        self.before_last()
            .saturating_add(self.0.last().map_or(0, Vec::len))
    }

    /// The slots there is room for.
    pub(super) fn capacity(&self) -> usize {
        self.before_last()
            .saturating_add(self.0.last().map_or(0, Vec::capacity))
    }

    fn before_last(&self) -> usize {
        self.0.len().saturating_sub(1).saturating_mul(BLOCK)
    }

    #[inline]
    pub(super) fn push(&mut self, value: T) {
        if let Some(last) = self.0.last_mut()
            && last.len() < last.capacity()
            && last.len() < BLOCK
        {
            last.push(value);
            return;
        }
        self.push_growing(value);
    }

    /// Appends `value` where the last block has no room for it.
    #[cold]
    fn push_growing(&mut self, value: T) {
        let first = self.0.len() <= 1;
        if let Some(last) = self.0.last_mut()
            && last.len() < BLOCK
        {
            let length = last.len();
            let wanted = if first {
                length.saturating_mul(2).clamp(4, BLOCK)
            } else {
                BLOCK
            };
            last.reserve_exact(wanted.saturating_sub(length));
            last.push(value);
            return;
        }
        let mut block = Vec::with_capacity(if self.0.is_empty() { 4 } else { BLOCK });
        block.push(value);
        self.0.push(block);
    }

    pub(super) fn last(&self) -> Option<&T> {
        self.0.last()?.last()
    }

    /// Takes the last value, and its block with it when it was the only one
    /// there.
    pub(super) fn pop(&mut self) -> Option<T> {
        let value = self.0.last_mut()?.pop();
        if self.0.len() > 1 && self.0.last().is_some_and(Vec::is_empty) {
            self.0.pop();
        }
        value
    }

    /// Gives back what the only block there is has past `slots` slots.
    pub(super) fn shrink_to(&mut self, slots: usize) {
        if let [only] = self.0.as_mut_slice() {
            only.shrink_to(slots);
        }
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &T> {
        self.0.iter().flatten()
    }
}
