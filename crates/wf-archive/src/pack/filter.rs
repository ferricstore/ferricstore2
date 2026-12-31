//! Which packs can have a Flow (ADR-068, decision 11): a bloom filter of a
//! pack's keys, which never says no for one that is there.

use sha2::{Digest, Sha256};

use super::bytes::{frame, unframed};
use super::{INDEX_MAGIC, PackError};

/// Bits for each Flow, and how many of them it sets: it says yes for one in a
/// hundred that is not there.
const BITS: usize = 10;
const PROBES: u64 = 7;

/// The keys of a pack, as far as bits can tell.
///
/// ```
/// use wf_archive::pack::Filter;
///
/// let keys = [(&b"acme"[..], &b"mail-1"[..])];
/// let filter = Filter::of(keys.len(), keys);
/// assert!(filter.may_have(b"acme", b"mail-1"));
/// assert!(!filter.may_have(b"acme", b"mail-2"));
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Filter(Vec<u8>);

/// Where a key's bits start and how far apart they are.
fn hashes(partition: &[u8], id: &[u8]) -> (u64, u64) {
    let mut sha = Sha256::new();
    // The length keeps `ab` + `c` from being `a` + `bc`.
    sha.update(
        u64::try_from(partition.len())
            .unwrap_or(u64::MAX)
            .to_be_bytes(),
    );
    sha.update(partition);
    sha.update(id);
    let sum = sha.finalize();
    let (parts, _) = sum.as_slice().as_chunks::<8>();
    let part = |index: usize| {
        let part = parts.get(index).copied().unwrap_or_default();
        u64::from_be_bytes(part)
    };
    (part(0), part(1) | 1)
}

impl Filter {
    /// The filter of `count` keys, each a partition and an id.
    pub fn of<'a>(count: usize, keys: impl IntoIterator<Item = (&'a [u8], &'a [u8])>) -> Self {
        let bytes = count.saturating_mul(BITS).div_ceil(8).max(8);
        let mut filter = Self(vec![0; bytes]);
        for (partition, id) in keys {
            filter.add(partition, id);
        }
        filter
    }

    fn add(&mut self, partition: &[u8], id: &[u8]) {
        for (byte, bit) in self.places(partition, id) {
            if let Some(byte) = self.0.get_mut(byte) {
                *byte |= bit;
            }
        }
    }

    /// The bytes and the bits in them that a key sets.
    fn places(&self, partition: &[u8], id: &[u8]) -> impl Iterator<Item = (usize, u8)> + use<> {
        let bits = u64::try_from(self.0.len())
            .unwrap_or(u64::MAX)
            .saturating_mul(8);
        let (start, step) = hashes(partition, id);
        (0..PROBES).filter_map(move |probe| {
            let place = start
                .wrapping_add(step.wrapping_mul(probe))
                .checked_rem(bits)?;
            let bit = 1_u8.checked_shl(u32::try_from(place & 7).ok()?)?;
            Some((usize::try_from(place >> 3).ok()?, bit))
        })
    }

    /// Whether the pack can have this Flow. No is certain.
    #[must_use]
    pub fn may_have(&self, partition: &[u8], id: &[u8]) -> bool {
        self.places(partition, id)
            .all(|(byte, bit)| self.0.get(byte).is_some_and(|byte| byte & bit != 0))
    }

    /// How many bytes it takes in memory.
    #[must_use]
    pub const fn weight(&self) -> usize {
        self.0.len()
    }

    /// Begins an index with it. Returns how much of the index that is.
    pub(super) fn write(&self, index: &mut Vec<u8>) -> Result<u32, PackError> {
        index.extend_from_slice(&INDEX_MAGIC);
        frame(index, &self.0, self.0.len())?;
        super::bytes::int(index.len())
    }

    /// The filter an index begins with; the rest of the index need not be there.
    ///
    /// # Errors
    /// Bytes that are not what was written.
    pub fn read(index: &[u8]) -> Result<Self, PackError> {
        let rest = index.strip_prefix(&INDEX_MAGIC).ok_or(PackError::Form)?;
        let (_, filter) = unframed(rest)?;
        if filter.stored.is_empty() {
            return Err(PackError::Damaged);
        }
        Ok(Self(filter.stored.to_vec()))
    }
}
