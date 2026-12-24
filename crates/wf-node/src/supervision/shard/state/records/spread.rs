//! A map that grows a little at a time (ADR-054): its entries are spread
//! over [`PARTS`] maps by a few bits of the key's hash, each part getting a
//! little more of them than the one before, so that the parts double one
//! after another and not together. One map takes twice its bytes at once when
//! it doubles, and three times until the old ones are given back.

use super::super::key::{Key, KeyLookup, KeyMap};

const PARTS: usize = 16;
/// Hash values that name a part, a power of two.
const NAMES: usize = 256;
/// Where in the hash they are: above the bits a map takes for a bucket, and
/// below the seven it keeps beside one.
const NAME_AT: u32 = 48;

/// How many of the [`NAMES`] name each part: `2^(part / 16)` times as many as
/// the first, so that between a doubling of the smallest and its next every
/// other part doubles once, evenly apart.
const SHARES: [u8; PARTS] = [
    11, 12, 12, 13, 13, 14, 15, 15, 16, 17, 18, 18, 19, 20, 21, 22,
];

/// The part each name stands for.
const PART_OF: [u8; NAMES] = {
    let mut parts = [0; NAMES];
    let [first, shares @ ..] = &SHARES;
    let (mut rest, mut shares) = (parts.as_mut_slice(), shares.as_slice());
    let (mut part, mut left) = (0, *first);
    while let Some((name, after)) = rest.split_first_mut() {
        while left == 0
            && let Some((share, others)) = shares.split_first()
        {
            part += 1;
            (left, shares) = (*share, others);
        }
        *name = part;
        left -= 1;
        rest = after;
    }
    parts
};

/// One part, and the most slots it had since it last shrank: entries that
/// left can leave a map less capacity than its table has.
struct Part<V> {
    map: KeyMap<V>,
    peak: usize,
}

/// Values by key, in parts.
pub(super) struct Spread<V> {
    parts: [Part<V>; PARTS],
    len: usize,
    /// The peaks of all parts.
    peak: usize,
}

impl<V> Default for Spread<V> {
    fn default() -> Self {
        Self {
            parts: std::array::from_fn(|_| Part {
                map: KeyMap::default(),
                peak: 0,
            }),
            len: 0,
            peak: 0,
        }
    }
}

/// The part of the key with this hash.
#[inline]
fn part_of(hash: u64) -> usize {
    let name = usize::from((hash >> NAME_AT).to_le_bytes()[0]);
    PART_OF.get(name).copied().map_or(0, usize::from)
}

impl<V> Spread<V> {
    #[inline]
    fn part(&self, hash: u64) -> Option<&KeyMap<V>> {
        self.parts.get(part_of(hash)).map(|part| &part.map)
    }

    #[inline]
    fn part_mut(&mut self, hash: u64) -> Option<&mut KeyMap<V>> {
        self.parts.get_mut(part_of(hash)).map(|part| &mut part.map)
    }

    #[inline]
    pub(super) const fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub(super) const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The slots its tables have, those of entries that left included.
    #[inline]
    pub(super) const fn capacity(&self) -> usize {
        self.peak
    }

    #[inline]
    pub(super) fn get(&self, key: &dyn KeyLookup) -> Option<&V> {
        self.part(key.key_hash())?.get(key)
    }

    /// [`Self::get`] without a dynamic call.
    #[inline]
    pub(super) fn get_key(&self, key: &Key) -> Option<&V> {
        self.part(key.key_hash())?.get(key)
    }

    #[inline]
    pub(super) fn get_key_value(&self, key: &dyn KeyLookup) -> Option<(&Key, &V)> {
        self.part(key.key_hash())?.get_key_value(key)
    }

    #[inline]
    pub(super) fn get_mut(&mut self, key: &dyn KeyLookup) -> Option<&mut V> {
        self.part_mut(key.key_hash())?.get_mut(key)
    }

    pub(super) fn insert(&mut self, key: Key, value: V) {
        let Some(part) = self.parts.get_mut(part_of(key.key_hash())) else {
            return;
        };
        if part.map.insert(key, value).is_none() {
            self.len = self.len.saturating_add(1);
        }
        let more = part.map.capacity().saturating_sub(part.peak);
        part.peak = part.peak.saturating_add(more);
        self.peak = self.peak.saturating_add(more);
    }

    pub(super) fn remove_entry(&mut self, key: &dyn KeyLookup) -> Option<(Key, V)> {
        let removed = self.part_mut(key.key_hash())?.remove_entry(key)?;
        self.len = self.len.saturating_sub(1);
        Some(removed)
    }

    /// Leaves each part room for twice what it has.
    pub(super) fn shrink(&mut self) {
        self.peak = 0;
        for part in &mut self.parts {
            part.map.shrink_to(part.map.len().saturating_mul(2));
            part.peak = part.map.capacity();
            self.peak = self.peak.saturating_add(part.peak);
        }
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (&Key, &V)> {
        self.parts.iter().flat_map(|part| &part.map)
    }

    #[cfg(test)]
    pub(super) fn keys(&self) -> impl Iterator<Item = &Key> {
        self.iter().map(|(key, _)| key)
    }

    pub(super) fn values_mut(&mut self) -> impl Iterator<Item = &mut V> {
        self.parts.iter_mut().flat_map(|part| part.map.values_mut())
    }
}
