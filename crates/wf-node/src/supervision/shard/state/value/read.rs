//! Reading owned and shared values by reference (`FLOW.VALUE.MGET`, audit
//! gaps G10 / G36 / G37).

use std::borrow::Cow;

use wf_application::commands::flow::record::{FlowMeta, RETAINED_NAMED, Retained};
use wf_application::commands::flow::term::Term;
use wf_application::commands::flow::value::{self, ValueRef};
use wf_application::commands::queue::Partition;
use wf_domain::workflow::FlowValue;
use wf_storage::cold::Location;

use super::super::super::image;
use super::super::super::image::project::{ExtractedValue, extract_cold_value};
use super::super::key::KeyRef;
use super::super::records::Placed;
use super::super::{Entry, ShardState};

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

fn outcome_from_extracted(value: ExtractedValue) -> ReadOutcome {
    match value {
        ExtractedValue::Bytes(bytes) => ReadOutcome::Bytes(bytes),
        ExtractedValue::Omitted(size) => ReadOutcome::Omitted(size),
    }
}

fn outcome_to_term(reference: &[u8], outcome: ReadOutcome, max_bytes: u64) -> Term {
    match outcome {
        ReadOutcome::Missing => Term::Nil,
        ReadOutcome::Omitted(size) => value::omitted_term(reference, size),
        ReadOutcome::Bytes(bytes) => value::read_term(reference, Some(&bytes), max_bytes),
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

struct PendingCold {
    slot: usize,
    reference: Vec<u8>,
    target: ValueRef,
}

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

    fn moved_shared(&self, reference: &[u8], max_bytes: u64) -> ReadOutcome {
        self.shared
            .get(reference)
            .map_or(ReadOutcome::Missing, |moved| {
                outcome_from_bytes(&moved.bytes, max_bytes)
            })
    }

    pub(in crate::supervision::shard::state) fn value_bytes(
        &mut self,
        now: u64,
        reference: &[u8],
    ) -> Option<Vec<u8>> {
        match self.read_one(now, reference, u64::MAX) {
            ReadOutcome::Bytes(bytes) => Some(bytes),
            ReadOutcome::Missing | ReadOutcome::Omitted(_) => None,
        }
    }

    fn read_one(&mut self, now: u64, reference: &[u8], max_bytes: u64) -> ReadOutcome {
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
        if let Some(outcome) = self.read_owned_single(&parsed.tag, &parsed.target, max_bytes) {
            return outcome;
        }
        // A value its owner's removal moved here because others hold it (G10).
        self.moved_shared(reference, max_bytes)
    }

    fn read_owned_single(
        &mut self,
        tag: &[u8],
        target: &ValueRef,
        max_bytes: u64,
    ) -> Option<ReadOutcome> {
        let partition = self.partition_for_tag(tag)?;
        let owner_id = owner_of(target)?;
        let defaults = self.defaults();
        let lookup = KeyRef::new(&partition, owner_id);
        match self.records.get(&lookup)? {
            Placed::Hot(entry) | Placed::Warm(entry, _) => {
                extract_from_entry(entry, &defaults, self.cold_store(), target, max_bytes)
            }
            Placed::Cold(stub) => {
                let loc = stub.location();
                if let Some(entry) = self.cold.cache.borrow().get(&loc) {
                    return extract_from_entry(
                        &entry,
                        &defaults,
                        self.cold_store(),
                        target,
                        max_bytes,
                    );
                }
                let extracted = self
                    .cold
                    .reader
                    .borrow_mut()
                    .read_with(loc, |bytes| {
                        extract_cold_value(bytes, self.cold_store(), target, max_bytes)
                    })
                    .ok()
                    .flatten()?;
                Some(outcome_from_extracted(extracted))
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
        if refs.len() <= 1 {
            return refs
                .into_iter()
                .map(|(position, reference)| {
                    let outcome = self.read_one(now, &reference, max_bytes);
                    (position, outcome_to_term(&reference, outcome, max_bytes))
                })
                .collect();
        }
        let defaults = self.defaults();
        let mut out: Vec<(usize, Term)> = Vec::with_capacity(refs.len());
        let mut pending_locs: Vec<Location> = Vec::new();
        let mut pending: Vec<PendingCold> = Vec::new();
        for (position, reference) in refs {
            let slot = out.len();
            match self.resolve_batch_item(now, &reference, max_bytes, &defaults) {
                BatchItem::Done(outcome) => {
                    out.push((position, outcome_to_term(&reference, outcome, max_bytes)));
                }
                BatchItem::Cold(loc, target) => {
                    out.push((position, Term::Nil));
                    pending_locs.push(loc);
                    pending.push(PendingCold {
                        slot,
                        reference,
                        target,
                    });
                }
            }
        }
        if !pending_locs.is_empty() {
            self.finish_cold_mget(&pending_locs, &pending, max_bytes, &mut out);
        }
        out
    }

    fn resolve_batch_item(
        &mut self,
        now: u64,
        reference: &[u8],
        max_bytes: u64,
        defaults: &FlowMeta,
    ) -> BatchItem {
        let Some(parsed) = value::parse_ref(reference) else {
            return BatchItem::Done(ReadOutcome::Missing);
        };
        if let ValueRef::Shared = parsed.target {
            let outcome = self
                .shared
                .get(reference)
                .filter(|shared| shared.expires_at.is_none_or(|at| at > now))
                .map_or(ReadOutcome::Missing, |shared| {
                    outcome_from_bytes(&shared.bytes, max_bytes)
                });
            return BatchItem::Done(outcome);
        }
        let Some(partition) = self.partition_for_tag(&parsed.tag) else {
            return BatchItem::Done(self.moved_shared(reference, max_bytes));
        };
        let Some(owner_id) = owner_of(&parsed.target) else {
            return BatchItem::Done(ReadOutcome::Missing);
        };
        let lookup = KeyRef::new(&partition, owner_id);
        match self.records.get(&lookup) {
            Some(Placed::Hot(entry) | Placed::Warm(entry, _)) => BatchItem::Done(
                extract_from_entry(
                    entry,
                    defaults,
                    self.cold_store(),
                    &parsed.target,
                    max_bytes,
                )
                .unwrap_or_else(|| self.moved_shared(reference, max_bytes)),
            ),
            Some(Placed::Cold(stub)) => {
                let loc = stub.location();
                if let Some(entry) = self.cold.cache.borrow().get(&loc) {
                    return BatchItem::Done(
                        extract_from_entry(
                            &entry,
                            defaults,
                            self.cold_store(),
                            &parsed.target,
                            max_bytes,
                        )
                        .unwrap_or_else(|| self.moved_shared(reference, max_bytes)),
                    );
                }
                BatchItem::Cold(loc, parsed.target)
            }
            None => BatchItem::Done(self.moved_shared(reference, max_bytes)),
        }
    }

    fn finish_cold_mget(
        &self,
        locs: &[Location],
        pending: &[PendingCold],
        max_bytes: u64,
        out: &mut [(usize, Term)],
    ) {
        let mut resolved = vec![false; pending.len()];
        let store = self.cold_store();
        self.cold
            .reader
            .borrow_mut()
            .read_batch_best_effort(locs, |idx, bytes| {
                let Some(item) = pending.get(idx) else {
                    return;
                };
                let Some(extracted) = extract_cold_value(bytes, store, &item.target, max_bytes)
                else {
                    return;
                };
                if let Some((_, slot_term)) = out.get_mut(item.slot) {
                    *slot_term = outcome_to_term(
                        &item.reference,
                        outcome_from_extracted(extracted),
                        max_bytes,
                    );
                }
                if let Some(flag) = resolved.get_mut(idx) {
                    *flag = true;
                }
            });
        for (item, done) in pending.iter().zip(resolved) {
            if !done && let Some((_, slot_term)) = out.get_mut(item.slot) {
                let fallback = self.moved_shared(&item.reference, max_bytes);
                *slot_term = outcome_to_term(&item.reference, fallback, max_bytes);
            }
        }
    }
}

enum BatchItem {
    Done(ReadOutcome),
    Cold(Location, ValueRef),
}

fn owner_of(target: &ValueRef) -> Option<&[u8]> {
    match target {
        ValueRef::Flow { id, .. } => Some(id.as_slice()),
        ValueRef::Named { owner, .. } => Some(owner.as_slice()),
        ValueRef::Shared => None,
    }
}
