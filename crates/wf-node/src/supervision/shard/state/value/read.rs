//! Reading owned and shared values by reference (`FLOW.VALUE.MGET`, audit
//! gaps G10 / G36 / G37).

mod extract;

use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::flow::term::Term;
use wf_application::commands::flow::value::{self, ValueRef};
use wf_application::commands::queue::Partition;
use wf_storage::cold::Location;

use super::super::super::image::project::{ExtractedValue, extract_cold_value};
use super::super::ShardState;
use super::super::key::KeyRef;
use super::super::records::Placed;
pub(super) use extract::ReadOutcome;
pub(in super::super) use extract::owner_of;
use extract::{extract_from_entry, outcome_from_bytes, outcome_to_term, read_at};

struct PendingCold {
    slot: usize,
    reference: Vec<u8>,
    target: ValueRef,
}

/// A value that is here and cannot be read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Unread;

/// What the hash tag of an auto bucket starts with.
const AUTO: &[u8] = b"fa:";

/// The auto bucket whose hash tag is `tag`; no named partition's tells its
/// name.
pub(in crate::supervision::shard::state) fn auto_for_tag(tag: &[u8]) -> Option<Partition> {
    let bucket = std::str::from_utf8(tag.strip_prefix(AUTO)?).ok()?;
    bucket.parse().ok().map(Partition::Auto)
}

impl ShardState {
    /// The partition of this shard whose hash tag is `tag`.
    pub(in crate::supervision::shard::state) fn partition_for_tag(
        &mut self,
        tag: &[u8],
    ) -> Option<Partition> {
        if tag.starts_with(AUTO) {
            return auto_for_tag(tag);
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
            ReadOutcome::Missing | ReadOutcome::Unread | ReadOutcome::Omitted(_) => None,
        }
    }

    /// The bytes behind `reference`, `None` when there are none.
    ///
    /// # Errors
    /// They are here and cannot be read.
    pub(in crate::supervision::shard::state) fn stored_value(
        &mut self,
        now: u64,
        reference: &[u8],
    ) -> Result<Option<Vec<u8>>, Unread> {
        match self.read_one(now, reference, u64::MAX) {
            ReadOutcome::Bytes(bytes) => Ok(Some(bytes)),
            ReadOutcome::Missing => Ok(None),
            ReadOutcome::Unread | ReadOutcome::Omitted(_) => Err(Unread),
        }
    }

    /// The bytes behind `reference`, or their size above `max_bytes`.
    pub(super) fn read_one(&mut self, now: u64, reference: &[u8], max_bytes: u64) -> ReadOutcome {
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
        let owned = self.read_owned_single(&parsed.tag, &parsed.target, max_bytes);
        self.or_moved(owned, reference, max_bytes)
    }

    /// What reading a value at its owner came to; when it gave none, the value
    /// the owner's removal moved here because others hold it (G10).
    fn or_moved(
        &self,
        owned: Option<ReadOutcome>,
        reference: &[u8],
        max_bytes: u64,
    ) -> ReadOutcome {
        let unread = match owned {
            None => ReadOutcome::Missing,
            Some(ReadOutcome::Unread) => ReadOutcome::Unread,
            Some(outcome) => return outcome,
        };
        match self.moved_shared(reference, max_bytes) {
            ReadOutcome::Missing => unread,
            moved => moved,
        }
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
            Placed::Hot(entry) | Placed::Warm(entry) => {
                let mut reader = self.cold.reader.borrow_mut();
                extract_from_entry(entry, &defaults, &mut reader, target, max_bytes)
            }
            Placed::Cold(stub) => {
                let loc = stub.location();
                if let Some(entry) = self.cold.cache.borrow().get(&loc) {
                    let mut reader = self.cold.reader.borrow_mut();
                    return extract_from_entry(&entry, &defaults, &mut reader, target, max_bytes);
                }
                let read = self
                    .cold
                    .reader
                    .borrow_mut()
                    .read_with(loc, |bytes| extract_cold_value(bytes, target, max_bytes));
                let Ok(extracted) = read else {
                    return Some(ReadOutcome::Unread);
                };
                match extracted? {
                    ExtractedValue::Bytes(bytes) => Some(ReadOutcome::Bytes(bytes)),
                    ExtractedValue::Omitted(size) => Some(ReadOutcome::Omitted(size)),
                    ExtractedValue::OnDisk(place) => {
                        Some(read_at(&mut self.cold.reader.borrow_mut(), place))
                    }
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
            Some(Placed::Hot(entry) | Placed::Warm(entry)) => {
                let outcome = self.extract_entry_or_shared(
                    entry,
                    defaults,
                    reference,
                    &parsed.target,
                    max_bytes,
                );
                BatchItem::Done(outcome)
            }
            Some(Placed::Cold(stub)) => {
                let loc = stub.location();
                if let Some(entry) = self.cold.cache.borrow().get(&loc) {
                    let outcome = self.extract_entry_or_shared(
                        &entry,
                        defaults,
                        reference,
                        &parsed.target,
                        max_bytes,
                    );
                    return BatchItem::Done(outcome);
                }
                BatchItem::Cold(loc, parsed.target)
            }
            None => BatchItem::Done(self.moved_shared(reference, max_bytes)),
        }
    }

    fn extract_entry_or_shared(
        &self,
        entry: &super::super::Entry,
        defaults: &FlowMeta,
        reference: &[u8],
        target: &ValueRef,
        max_bytes: u64,
    ) -> ReadOutcome {
        let mut reader = self.cold.reader.borrow_mut();
        let owned = extract_from_entry(entry, defaults, &mut reader, target, max_bytes);
        self.or_moved(owned, reference, max_bytes)
    }

    fn finish_cold_mget(
        &self,
        locs: &[Location],
        pending: &[PendingCold],
        max_bytes: u64,
        out: &mut [(usize, Term)],
    ) {
        let mut acc = ColdMgetAcc {
            resolved: vec![false; pending.len()],
            on_disk_locs: Vec::new(),
            on_disk_items: Vec::new(),
        };
        self.cold
            .reader
            .borrow_mut()
            .read_batch_best_effort(locs, |idx, bytes| {
                apply_cold_image_value(idx, bytes, pending, max_bytes, out, &mut acc);
            });
        if !acc.on_disk_locs.is_empty() {
            self.finish_on_disk_mget(pending, max_bytes, out, &mut acc);
        }
        for (item, done) in pending.iter().zip(acc.resolved) {
            if !done && let Some((_, slot_term)) = out.get_mut(item.slot) {
                let fallback = self.moved_shared(&item.reference, max_bytes);
                *slot_term = outcome_to_term(&item.reference, fallback, max_bytes);
            }
        }
    }

    fn finish_on_disk_mget(
        &self,
        pending: &[PendingCold],
        max_bytes: u64,
        out: &mut [(usize, Term)],
        acc: &mut ColdMgetAcc,
    ) {
        self.cold.reader.borrow_mut().read_batch_best_effort(
            &acc.on_disk_locs,
            |pos, val_bytes| {
                let Some(item) = acc.on_disk_items.get(pos).and_then(|&idx| pending.get(idx))
                else {
                    return;
                };
                if let Some((_, slot_term)) = out.get_mut(item.slot) {
                    *slot_term = value::read_term(&item.reference, Some(val_bytes), max_bytes);
                }
                if let Some(&idx) = acc.on_disk_items.get(pos)
                    && let Some(flag) = acc.resolved.get_mut(idx)
                {
                    *flag = true;
                }
            },
        );
    }
}

struct ColdMgetAcc {
    resolved: Vec<bool>,
    on_disk_locs: Vec<Location>,
    on_disk_items: Vec<usize>,
}

fn apply_cold_image_value(
    idx: usize,
    bytes: &[u8],
    pending: &[PendingCold],
    max_bytes: u64,
    out: &mut [(usize, Term)],
    acc: &mut ColdMgetAcc,
) {
    let Some(item) = pending.get(idx) else {
        return;
    };
    let Some(extracted) = extract_cold_value(bytes, &item.target, max_bytes) else {
        return;
    };
    let term = match extracted {
        ExtractedValue::Bytes(bytes) => {
            outcome_to_term(&item.reference, ReadOutcome::Bytes(bytes), max_bytes)
        }
        ExtractedValue::Omitted(size) => value::omitted_term(&item.reference, size),
        ExtractedValue::OnDisk(val_loc) => {
            acc.on_disk_locs.push(val_loc);
            acc.on_disk_items.push(idx);
            return;
        }
    };
    if let Some((_, slot_term)) = out.get_mut(item.slot) {
        *slot_term = term;
    }
    if let Some(flag) = acc.resolved.get_mut(idx) {
        *flag = true;
    }
}

enum BatchItem {
    Done(ReadOutcome),
    Cold(Location, ValueRef),
}
