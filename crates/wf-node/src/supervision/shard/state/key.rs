//! A Flow's key and the hash maps the shard's indexes use (ADR-015).

use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::{BuildHasher, Hash, Hasher};
use std::ops::Deref;
use std::sync::{Arc, OnceLock};

use wf_application::commands::queue::Partition;

/// A hash map on the shard's hot paths: foldhash, randomly seeded per map,
/// several times cheaper than `SipHash` on short keys (ADR-015).
pub(crate) type Map<K, V> = HashMap<K, V, foldhash::fast::RandomState>;

/// A Flow's partition and id for a lookup; the records table finds a
/// [`Key`] by it without allocating one.
pub(crate) type Parts = (Partition, Vec<u8>);

/// What a [`Key`] holds: the partition and the id, which is exactly as long
/// as it is, so a Key's block stays in mimalloc's 64-byte class.
pub(crate) type KeyParts = (Partition, Box<[u8]>);

/// Process-wide randomly seeded foldhash state (ADR-015) used once when a
/// [`Key`] or [`KeyRef`] is created so repeated table lookups and rehashes
/// reuse the cached 64-bit hash with zero byte hashing.
static KEY_HASHER: OnceLock<foldhash::fast::RandomState> = OnceLock::new();

#[inline]
pub(crate) fn hash_key_parts(partition: &Partition, id: &[u8]) -> u64 {
    #[cfg(test)]
    hash_calls::bump();
    seeded_hash(partition, id)
}

#[inline]
fn seeded_hash(partition: &Partition, id: &[u8]) -> u64 {
    KEY_HASHER
        .get_or_init(foldhash::fast::RandomState::default)
        .hash_one((partition, id))
}

/// The hash of a Flow's partition and id, as [`KeyRef`] computed it. A caller
/// that looked the Flow up and then stores it builds the stored [`Key`] with
/// [`flow_key_hashed`] instead of hashing the same bytes again.
#[derive(Clone, Copy, Debug)]
pub(crate) struct KeyHash(u64);

/// Test seam: how many Flow keys were hashed on this thread, so a test can
/// hold a path to one hash of the key per Flow it touches.
#[cfg(test)]
pub(crate) mod hash_calls {
    use std::cell::Cell;

    use super::{KeyHash, Partition, seeded_hash};

    thread_local! {
        static CALLS: Cell<usize> = const { Cell::new(0) };
    }

    pub(super) fn bump() {
        CALLS.with(|calls| calls.set(calls.get().saturating_add(1)));
    }

    /// The hashes since the last call on this thread, and back to none.
    pub(crate) fn take() -> usize {
        CALLS.with(|calls| calls.replace(0))
    }

    /// Checks that `hash` is the hash of these bytes: a hash handed on for
    /// another key would store the Flow where no lookup of it looks.
    pub(super) fn assert_hash_of(hash: KeyHash, partition: &Partition, id: &[u8]) {
        assert_eq!(
            hash.0,
            seeded_hash(partition, id),
            "the hash of another key"
        );
    }
}

/// Pass-through hasher for [`KeyMap`], consuming the precomputed randomly
/// seeded 64-bit hash written by [`Key`] / [`KeyLookup`].
#[derive(Default)]
pub(crate) struct IdentityHasher(u64);

impl Hasher for IdentityHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        self.0 = KEY_HASHER
            .get_or_init(foldhash::fast::RandomState::default)
            .hash_one(bytes);
    }

    #[inline]
    fn write_u64(&mut self, value: u64) {
        self.0 = value;
    }
}

/// [`BuildHasher`] pairing with [`Key`]'s precomputed foldhash digest.
#[derive(Clone, Copy, Default)]
pub(crate) struct IdentityBuildHasher;

impl BuildHasher for IdentityBuildHasher {
    type Hasher = IdentityHasher;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        IdentityHasher(0)
    }
}

/// Hash map keyed by [`Key`] using its precomputed randomly-seeded hash so
/// lookups, demotions, and `stubs` rehashes do zero byte hashing.
pub(crate) type KeyMap<V> = HashMap<Key, V, IdentityBuildHasher>;

/// Borrowed lookup view of a Flow key (`(&Partition, &[u8])`), exposing a
/// precomputed randomly-seeded hash matching [`Key`].
pub(crate) trait KeyLookup {
    /// The partition and Flow id bytes.
    fn key_parts(&self) -> (&Partition, &[u8]);
    /// Randomly-seeded foldhash digest of `(partition, id)`.
    fn key_hash(&self) -> u64;
}

impl PartialEq for dyn KeyLookup + '_ {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.key_parts() == other.key_parts()
    }
}

impl Eq for dyn KeyLookup + '_ {}

impl Hash for dyn KeyLookup + '_ {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.key_hash());
    }
}

/// Zero-allocation lookup pair borrowing `(&Partition, &[u8])` with its hash
/// computed once on construction so multi-table probes never re-hash.
#[derive(Clone, Copy)]
pub(crate) struct KeyRef<'a> {
    partition: &'a Partition,
    id: &'a [u8],
    hash: u64,
}

impl<'a> KeyRef<'a> {
    #[inline]
    pub(crate) fn new(partition: &'a Partition, id: &'a [u8]) -> Self {
        Self {
            partition,
            id,
            hash: hash_key_parts(partition, id),
        }
    }
}

impl<'a> KeyRef<'a> {
    /// A lookup that carries a hash already computed for these bytes (by a
    /// [`KeyRef`] or the [`Key`] stored under them), so no table probe of it
    /// hashes them again. Checked in tests.
    #[inline]
    pub(crate) fn with_hash(partition: &'a Partition, id: &'a [u8], hash: KeyHash) -> Self {
        #[cfg(test)]
        hash_calls::assert_hash_of(hash, partition, id);
        Self {
            partition,
            id,
            hash: hash.0,
        }
    }

    /// The hash this lookup carries.
    #[inline]
    pub(crate) const fn hash(&self) -> KeyHash {
        KeyHash(self.hash)
    }
}

impl KeyLookup for KeyRef<'_> {
    #[inline]
    fn key_parts(&self) -> (&Partition, &[u8]) {
        (self.partition, self.id)
    }

    #[inline]
    fn key_hash(&self) -> u64 {
        self.hash
    }
}

impl KeyLookup for Parts {
    #[inline]
    fn key_parts(&self) -> (&Partition, &[u8]) {
        (&self.0, self.1.as_slice())
    }

    #[inline]
    fn key_hash(&self) -> u64 {
        hash_key_parts(&self.0, self.1.as_slice())
    }
}

impl KeyLookup for KeyParts {
    #[inline]
    fn key_parts(&self) -> (&Partition, &[u8]) {
        (&self.0, &self.1)
    }

    #[inline]
    fn key_hash(&self) -> u64 {
        hash_key_parts(&self.0, &self.1)
    }
}

#[derive(Debug)]
struct KeyInner {
    hash: u64,
    parts: KeyParts,
}

/// A Flow's partition and id, shared by the records table and every index
/// that names the Flow, carrying its precomputed randomly-seeded hash so an
/// index entry costs a reference count and zero re-hashing (ADR-015).
#[derive(Clone, Debug)]
pub(crate) struct Key(Arc<KeyInner>);

impl Key {
    /// The partition and id as the owned pair a command or a lookup carries.
    pub(crate) fn to_parts(&self) -> Parts {
        (self.0.parts.0.clone(), self.0.parts.1.to_vec())
    }

    /// The hash computed when this key was built.
    #[inline]
    pub(crate) fn cached_hash(&self) -> KeyHash {
        KeyHash(self.0.hash)
    }
}

impl Deref for Key {
    type Target = KeyParts;

    #[inline]
    fn deref(&self) -> &KeyParts {
        &self.0.parts
    }
}

impl PartialEq for Key {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
            || (self.0.hash == other.0.hash && self.0.parts == other.0.parts)
    }
}

impl Eq for Key {}

impl PartialOrd for Key {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Key {
    #[inline]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.parts.cmp(&other.0.parts)
    }
}

impl Hash for Key {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.0.hash);
    }
}

impl KeyLookup for Key {
    #[inline]
    fn key_parts(&self) -> (&Partition, &[u8]) {
        (&self.0.parts.0, &self.0.parts.1)
    }

    #[inline]
    fn key_hash(&self) -> u64 {
        self.0.hash
    }
}

impl<'a> Borrow<dyn KeyLookup + 'a> for Key {
    #[inline]
    fn borrow(&self) -> &(dyn KeyLookup + 'a) {
        self
    }
}

#[cfg(test)]
impl Key {
    /// Whether both are the one allocation, not two equal keys.
    pub(crate) fn shares(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// Bytes of the one allocation a key makes: the two counts of the `Arc`
    /// and what it shares.
    pub(crate) const fn block_bytes() -> usize {
        size_of::<KeyInner>() + 2 * size_of::<usize>()
    }
}

/// The key of the Flow `id` in `partition` with the hash a [`KeyRef`] of the
/// same bytes already computed (checked in tests).
pub(crate) fn flow_key_hashed(partition: Partition, id: Vec<u8>, hash: KeyHash) -> Key {
    #[cfg(test)]
    hash_calls::assert_hash_of(hash, &partition, &id);
    Key(Arc::new(KeyInner {
        hash: hash.0,
        parts: (partition, id.into_boxed_slice()),
    }))
}

/// The key of the Flow `id` in `partition`, precomputing its seeded hash once.
pub(crate) fn flow_key(partition: Partition, id: Vec<u8>) -> Key {
    let hash = hash_key_parts(&partition, &id);
    Key(Arc::new(KeyInner {
        hash,
        parts: (partition, id.into_boxed_slice()),
    }))
}
