//! Which old values of a Flow nothing names any more (ADR-069).
//!
//! A Flow keeps a replaced value while an event of its history names it, so
//! that history shows it and a rewind brings it back, and while the Flow has
//! it attached to itself. What other Flows hold their shard knows.

use std::collections::{HashMap, HashSet};
use std::ops::Range;

use super::{FlowMeta, RETAINED_NAMED, RetainedKey};
use crate::commands::flow::{json, keys, value};
use crate::commands::queue::Partition;

/// The old values of one Flow that nothing seen so far names: all of them at
/// first, and fewer with each event.
///
/// ```
/// use wf_application::commands::flow::record::{FlowMeta, RETAINED_PAYLOAD, Unnamed};
/// use wf_application::commands::queue::Partition;
/// let mut meta = FlowMeta::default();
/// for version in 1..4 {
///     meta.retain((RETAINED_PAYLOAD, b"", version), b"old");
/// }
/// let mut unnamed = Unnamed::of(&meta, &Partition::parse(b"p"), b"flow-1");
/// // Two events: one with the payload of version 2, one with that of 3.
/// unnamed.event([2, 0, 0]);
/// unnamed.event([3, 0, 0]);
/// let left: Vec<_> = unnamed.left().collect();
/// assert_eq!(left, [(RETAINED_PAYLOAD, Vec::new(), 1)]);
/// ```
#[derive(Debug)]
pub struct Unnamed {
    /// What the references of the Flow's named values begin with.
    named: Vec<u8>,
    /// What those of its payloads, results and errors do, up to the kind.
    others: Vec<u8>,
    id: Vec<u8>,
    /// The named values, each by what its reference ends with.
    values: HashMap<Vec<u8>, RetainedKey>,
    /// The kind and version of the others.
    versions: HashSet<(u8, u64)>,
    /// What the last event named.
    last: [u64; 3],
}

impl Unnamed {
    /// The old values of the Flow `id` in `partition`, whose fields are `meta`,
    /// but for those it has attached to itself.
    #[must_use]
    pub fn of(meta: &FlowMeta, partition: &Partition, id: &[u8]) -> Self {
        let (mut values, mut versions) = (HashMap::new(), HashSet::new());
        for key in meta.retained.keys() {
            let (kind, name, version) = key;
            if *kind == RETAINED_NAMED {
                values.insert(keys::named_value_end(name, *version), key.clone());
            } else {
                versions.insert((*kind, *version));
            }
        }
        let mut unnamed = Self {
            named: keys::named_value_prefix(partition, id),
            others: keys::value_prefix(partition),
            id: id.to_vec(),
            values,
            versions,
            last: [0; 3],
        };
        for reference in meta.value_refs.values().chain(&meta.payload_ref) {
            unnamed.reference(reference);
        }
        unnamed
    }

    /// Whether something names each of them.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.values.is_empty() && self.versions.is_empty()
    }

    /// An event names these versions of the payload, result and error, 0 for
    /// none.
    pub fn event(&mut self, versions: [u64; 3]) {
        // Most events have what the one before had.
        if versions == self.last {
            return;
        }
        self.last = versions;
        for (kind, version) in super::retained::KINDS.into_iter().zip(versions) {
            self.versions.remove(&(kind, version));
        }
    }

    /// An event carries `list` as its `value_refs`. `None` when it cannot be
    /// read: then what is left may be named there.
    pub fn list(&mut self, list: &[u8]) -> Option<json::Listed> {
        json::Listed::read(list, |reference| self.reference(reference))
    }

    /// An event carries `list`, which is `listed` with other bytes at `changed`
    /// in place of `had` bytes there. `None` as [`Self::list`].
    pub fn relist(
        &mut self,
        listed: &mut json::Listed,
        list: &[u8],
        changed: Range<usize>,
        had: usize,
    ) -> Option<()> {
        listed.reread(list, changed, had, |reference| self.reference(reference))
    }

    /// Something names `reference`, which may be of another Flow.
    fn reference(&mut self, reference: &[u8]) {
        if let Some(end) = reference.strip_prefix(self.named.as_slice()) {
            self.values.remove(end);
        } else if let Some(version) = self.version(reference) {
            self.versions.remove(&version);
        }
    }

    /// The kind and version of the Flow's payload, result or error that
    /// `reference` names.
    fn version(&self, reference: &[u8]) -> Option<(u8, u64)> {
        let rest = reference.strip_prefix(self.others.as_slice())?;
        let (kind, rest) = rest.split_first()?;
        let version = rest
            .strip_prefix(b":")?
            .strip_prefix(self.id.as_slice())?
            .strip_prefix(b":")?;
        Some((*kind, value::number(version)?))
    }

    /// Those that nothing named, in no order.
    pub fn left(self) -> impl Iterator<Item = RetainedKey> {
        let versions = self.versions.into_iter();
        let versions = versions.map(|(kind, version)| (kind, Vec::new(), version));
        self.values.into_values().chain(versions)
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::super::queue::Partition;
    use super::super::super::keys;
    use super::super::{FlowMeta, RETAINED_ERROR, RETAINED_NAMED, RETAINED_PAYLOAD, RetainedKey};
    use super::Unnamed;

    const ID: &[u8] = b"flow:1";

    fn partition() -> Partition {
        Partition::parse(b"p")
    }

    /// A Flow with old payloads and errors 1 to 3 and as many of `doc`.
    fn flow() -> FlowMeta {
        let mut meta = FlowMeta::default();
        for version in 1..4 {
            meta.retain((RETAINED_PAYLOAD, b"", version), b"old");
            meta.retain((RETAINED_ERROR, b"", version), b"old");
            meta.retain((RETAINED_NAMED, b"doc", version), b"old");
        }
        meta
    }

    fn left(unnamed: Unnamed) -> Vec<RetainedKey> {
        let mut left: Vec<_> = unnamed.left().collect();
        left.sort();
        left
    }

    fn versions(kind: u8, name: &[u8], versions: &[u64]) -> Vec<RetainedKey> {
        let key = |version: &u64| (kind, name.to_vec(), *version);
        versions.iter().map(key).collect()
    }

    #[test]
    fn what_a_flow_attached_to_itself_is_named() {
        let mut meta = flow();
        let own = |kind, version| keys::value_ref(&partition(), kind, ID, version);
        let doc = keys::named_value_ref(&partition(), ID, b"doc", 2);
        meta.payload_ref = Some(own('p', 1));
        meta.value_refs.insert(b"a".to_vec(), doc);
        meta.value_refs.insert(b"b".to_vec(), own('e', 3));
        // Of other Flows, and what is no reference.
        let other = keys::value_ref(&partition(), 'p', b"flow", 2);
        meta.value_refs.insert(b"c".to_vec(), other);
        let there = Partition::parse(b"q");
        meta.value_refs
            .insert(b"d".to_vec(), keys::named_value_ref(&there, ID, b"doc", 1));
        meta.value_refs.insert(b"e".to_vec(), b"f:{".to_vec());
        let expected = [
            versions(RETAINED_ERROR, b"", &[1, 2]),
            versions(RETAINED_NAMED, b"doc", &[1, 3]),
            versions(RETAINED_PAYLOAD, b"", &[2, 3]),
        ];
        let unnamed = Unnamed::of(&meta, &partition(), ID);
        assert_eq!(left(unnamed), expected.concat());
    }

    #[test]
    fn a_list_that_cannot_be_read_says_so() {
        let mut unnamed = Unnamed::of(&flow(), &partition(), ID);
        assert!(unnamed.list(b"{\"doc\":{\"ref\":\"cut").is_none());
        assert!(unnamed.list(b"{}").is_some());
        assert!(!unnamed.is_empty());
    }
}
