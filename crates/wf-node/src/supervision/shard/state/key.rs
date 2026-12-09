//! A Flow's key and the hash map the shard's indexes use (ADR-015).

use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::ops::Deref;
use std::sync::Arc;

use wf_application::commands::queue::Partition;

/// A hash map on the shard's hot paths: foldhash, randomly seeded per map,
/// several times cheaper than `SipHash` on short keys (ADR-015).
pub(crate) type Map<K, V> = HashMap<K, V, foldhash::fast::RandomState>;

/// A Flow's partition and id for a lookup; the records table finds a
/// [`Key`] by it without allocating one.
pub(crate) type Parts = (Partition, Vec<u8>);

/// Borrowed lookup view of a Flow key (`(&Partition, &[u8])`), hashing
/// identically to [`Key`] and [`Parts`] so table probes allocate nothing.
pub(crate) trait KeyLookup {
    /// The partition and Flow id bytes.
    fn key_parts(&self) -> (&Partition, &[u8]);
}

impl PartialEq for dyn KeyLookup + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.key_parts() == other.key_parts()
    }
}

impl Eq for dyn KeyLookup + '_ {}

impl Hash for dyn KeyLookup + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        let (partition, id) = self.key_parts();
        partition.hash(state);
        id.hash(state);
    }
}

/// Zero-allocation lookup pair borrowing `(&Partition, &[u8])`.
pub(crate) struct KeyRef<'a>(pub(crate) &'a Partition, pub(crate) &'a [u8]);

impl KeyLookup for KeyRef<'_> {
    fn key_parts(&self) -> (&Partition, &[u8]) {
        (self.0, self.1)
    }
}

/// A Flow's partition and id, shared by the records table and every index
/// that names the Flow, so an index entry costs a reference count instead
/// of a copy of the id (ADR-015).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Key(Arc<Parts>);

impl Deref for Key {
    type Target = Parts;

    fn deref(&self) -> &Parts {
        &self.0
    }
}

impl Hash for Key {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.0.hash(state);
        self.0.1.as_slice().hash(state);
    }
}

impl Borrow<Parts> for Key {
    fn borrow(&self) -> &Parts {
        &self.0
    }
}

impl KeyLookup for Key {
    fn key_parts(&self) -> (&Partition, &[u8]) {
        (&self.0.0, self.0.1.as_slice())
    }
}

impl<'a> Borrow<dyn KeyLookup + 'a> for Key {
    fn borrow(&self) -> &(dyn KeyLookup + 'a) {
        self
    }
}

/// The key of the Flow `id` in `partition`.
pub(crate) fn flow_key(partition: Partition, id: Vec<u8>) -> Key {
    Key(Arc::new((partition, id)))
}
