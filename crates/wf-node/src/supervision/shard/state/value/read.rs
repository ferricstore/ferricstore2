//! Reading owned and shared values by reference (`FLOW.VALUE.MGET`, audit
//! gaps G10 / G36 / G37).

use std::borrow::Cow;

use wf_application::commands::flow::record::{FlowMeta, RETAINED_NAMED, Retained};
use wf_application::commands::flow::term::Term;
use wf_application::commands::flow::value::{self, ValueRef};
use wf_application::commands::queue::Partition;
use wf_domain::workflow::FlowValue;

use super::super::super::image;
use super::super::cold::Seen;
use super::super::key::KeyRef;
use super::super::records::Placed;
use super::super::{Entry, Map, ShardState};

enum ReadOutcome {
    Missing,
    Bytes(Vec<u8>),
    Omitted(u64),
}

fn outcome_from_bytes(bytes: &[u8], max_bytes: u64) -> ReadOutcome {
    let size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    if size > max_bytes {
        ReadOutcome::Omitted(size)
    } else {
        ReadOutcome::Bytes(bytes.to_vec())
    }
}

fn read_flow_value(
    store: &wf_storage::cold::ColdStore,
    value: &FlowValue,
    max_bytes: u64,
) -> Option<ReadOutcome> {
    let size = u64::try_from(value.len()).unwrap_or(u64::MAX);
    if size > max_bytes {
        return Some(ReadOutcome::Omitted(size));
    }
    image::value_bytes(store, value)
        .map(Cow::into_owned)
        .map(ReadOutcome::Bytes)
}

fn read_retained(
    store: &wf_storage::cold::ColdStore,
    kept: &Retained,
    max_bytes: u64,
) -> Option<ReadOutcome> {
    let size = match kept {
        Retained::Bytes(bytes) => u64::try_from(bytes.len()).unwrap_or(u64::MAX),
        Retained::Stored(stored) => u64::from(stored.length),
    };
    if size > max_bytes {
        return Some(ReadOutcome::Omitted(size));
    }
    image::kept_bytes(store, kept)
        .map(Cow::into_owned)
        .map(ReadOutcome::Bytes)
}

fn extract_from_entry(
    entry: &Entry,
    defaults: &FlowMeta,
    store: &wf_storage::cold::ColdStore,
    target: &ValueRef,
    max_bytes: u64,
) -> Option<ReadOutcome> {
    match target {
        ValueRef::Flow { kind, version, .. } => {
            let meta = entry.meta.as_deref().unwrap_or(defaults);
            let record = &entry.record;
            let (current, stored) = match *kind {
                b'p' => (record.payload(), meta.payload_version),
                b'r' => (record.result(), meta.result_version),
                _ => (record.error(), meta.error_version),
            };
            if stored == *version {
                current.and_then(|value| read_flow_value(store, value, max_bytes))
            } else {
                // A replaced version (ADR-016 phase C), on disk or not.
                meta.retained(*kind, b"", *version)
                    .and_then(|kept| read_retained(store, kept, max_bytes))
            }
        }
        ValueRef::Named { name, version, .. } => {
            let meta = entry.meta.as_deref()?;
            match meta.values.get(name) {
                Some(value) if value.version == *version => {
                    let size = u64::try_from(value.bytes.len()).unwrap_or(u64::MAX);
                    if size > max_bytes {
                        Some(ReadOutcome::Omitted(size))
                    } else {
                        Some(ReadOutcome::Bytes(value.bytes.clone()))
                    }
                }
                _ => meta
                    .retained(RETAINED_NAMED, name, *version)
                    .and_then(|kept| read_retained(store, kept, max_bytes)),
            }
        }
        ValueRef::Shared => None,
    }
}

type ColdBatchCache = Map<(Partition, Vec<u8>), Option<Box<Entry>>>;

impl ShardState {
    /// The partition of this shard whose hash tag is `tag`.
    fn partition_for_tag(&mut self, tag: &[u8]) -> Option<Partition> {
        if let Some(bucket) = tag.strip_prefix(b"fa:") {
            return std::str::from_utf8(bucket)
                .ok()?
                .parse()
                .ok()
                .map(Partition::Auto);
        }
        let tag = std::str::from_utf8(tag).ok()?;
        if !self.tags.contains_key(tag) && self.tags_at != self.next_sequence {
            self.rebuild_tags();
        }
        self.tags.get(tag).cloned()
    }

    /// Indexes the hash tags of every active named partition on this shard in
    /// O(partitions) rather than scanning every Flow record/stub.
    fn rebuild_tags(&mut self) {
        self.tags_at = self.next_sequence;
        let missing: Vec<(String, Partition)> = self
            .partitions
            .iter_named()
            .filter_map(|partition| {
                let tag = partition.tag();
                (!self.tags.contains_key(&tag)).then(|| (tag, partition.clone()))
            })
            .collect();
        for (tag, partition) in missing {
            self.tags.insert(tag, partition);
        }
    }

    pub(in crate::supervision::shard::state) fn value_bytes(
        &mut self,
        now: u64,
        reference: &[u8],
    ) -> Option<Vec<u8>> {
        match self.read_one(now, reference, u64::MAX, None) {
            ReadOutcome::Bytes(bytes) => Some(bytes),
            ReadOutcome::Missing | ReadOutcome::Omitted(_) => None,
        }
    }

    fn read_one(
        &mut self,
        now: u64,
        reference: &[u8],
        max_bytes: u64,
        mut cache: Option<&mut ColdBatchCache>,
    ) -> ReadOutcome {
        let Some(parsed) = value::parse_ref(reference) else {
            return ReadOutcome::Missing;
        };
        if let ValueRef::Shared = parsed.target {
            return self
                .shared
                .get(reference)
                .filter(|shared| shared.expires_at.is_none_or(|at| at > now))
                .map_or(ReadOutcome::Missing, |shared| {
                    outcome_from_bytes(&shared.bytes, max_bytes)
                });
        }
        if let Some(outcome) = self.read_owned(&parsed.tag, &parsed.target, max_bytes, &mut cache) {
            return outcome;
        }
        // A value its owner's removal moved here because others hold it
        // (audit gap G10).
        self.shared
            .get(reference)
            .map_or(ReadOutcome::Missing, |moved| {
                outcome_from_bytes(&moved.bytes, max_bytes)
            })
    }

    fn read_owned(
        &mut self,
        tag: &[u8],
        target: &ValueRef,
        max_bytes: u64,
        cache: &mut Option<&mut ColdBatchCache>,
    ) -> Option<ReadOutcome> {
        let partition = self.partition_for_tag(tag)?;
        let owner_id = match target {
            ValueRef::Flow { id, .. } => id.as_slice(),
            ValueRef::Named { owner, .. } => owner.as_slice(),
            ValueRef::Shared => return None,
        };
        let defaults = self.defaults();
        let lookup = KeyRef::new(&partition, owner_id);
        match self.records.get(&lookup)? {
            Placed::Hot(entry) | Placed::Warm(entry, _) => {
                extract_from_entry(entry, &defaults, self.cold_store(), target, max_bytes)
            }
            Placed::Cold(stub) => {
                if let Some(cache) = cache.as_deref_mut() {
                    let cache_key = (partition.clone(), owner_id.to_vec());
                    let cached = cache
                        .entry(cache_key)
                        .or_insert_with(|| self.load(&partition, stub).ok());
                    let entry = cached.as_deref()?;
                    extract_from_entry(entry, &defaults, self.cold_store(), target, max_bytes)
                } else {
                    let seen = Seen::Loaded(self.load(&partition, stub).ok()?);
                    extract_from_entry(&seen, &defaults, self.cold_store(), target, max_bytes)
                }
            }
        }
    }

    /// `FLOW.VALUE.MGET` for the references this shard owns.
    pub(crate) fn read_values(
        &mut self,
        now: u64,
        refs: Vec<(usize, Vec<u8>)>,
        max_bytes: u64,
    ) -> Vec<(usize, Term)> {
        let use_cache = refs.len() > 1;
        let mut cache = ColdBatchCache::default();
        refs.into_iter()
            .map(|(position, reference)| {
                let outcome =
                    self.read_one(now, &reference, max_bytes, use_cache.then_some(&mut cache));
                let term = match outcome {
                    ReadOutcome::Missing => Term::Nil,
                    ReadOutcome::Omitted(size) => value::omitted_term(&reference, size),
                    ReadOutcome::Bytes(bytes) => {
                        value::read_term(&reference, Some(&bytes), max_bytes)
                    }
                };
                (position, term)
            })
            .collect()
    }
}
