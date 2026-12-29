//! Current values above 64 KiB on disk (ADR-029).
//!
//! A running Flow's payload, result or error larger than any read returns
//! inline goes to the cold writer once it has waited in memory for the
//! node's delay (`value_disk_after`), or at once on a node short of memory
//! (ADR-054), into the files kept versions use (ADR-016 phase D): a Flow
//! done sooner takes it to disk once, in its own image, instead of twice.
//! At most [`Pressure::sending`] bytes a shard are on their way at once, so
//! that a burst waits in the Flows and not in copies for the writer. Once
//! durable, the record names where it is ([`FlowValue::OnDisk`]) and the
//! Flow's fields hold its file ([`Placed`]); reads take the bytes from the
//! file. A finished Flow's
//! values go to disk inside its own image instead, and a schedule keeps
//! its definition in memory. A snapshot names the place; a cold image and
//! a portable image read the bytes back; a logged after-image names the
//! value the Flow has, which every member and replay holds at that point
//! of the log: in memory, or in the Flow's cold image on a member that
//! demoted the finished Flow sooner than the leader.

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use wf_application::commands::flow::record::{
    DEFAULT_PAYLOAD_MAX_BYTES, FlowMeta, Placed as Holds, StoredValue,
};
use wf_application::commands::flow::schedule::SCHEDULE_TYPE;
use wf_application::commands::queue::Partition;
use wf_domain::workflow::{FlowValue, OnDisk, ValueSlot, WorkflowRecord, WorkflowStatus};
use wf_storage::cold::{ColdBatch, ColdStore, Location};

use crate::supervision::pressure::{Pressure, Resource};

use super::super::image::Found;
use super::cold::answer::Answer;
use super::records::Placed;
use super::{Entry, Key, Map, ShardState, flow_key, size};

#[cfg(test)]
mod tests;

/// The cold writer's group for values on disk: the one kept versions use,
/// whose files roll by size only.
const VALUES: u64 = u64::MAX;

/// A value handed to the writer, with where it is once durable (`None`
/// when it was not written).
pub(super) struct Moving {
    key: Key,
    slot: ValueSlot,
    /// The bytes written, to find exactly the same value: a checksum told
    /// other bytes of the same length and CRC32 for it.
    bytes: Arc<Vec<u8>>,
    pub(super) location: Option<Location>,
}

/// A shard's values waiting to go to disk and those on their way.
pub(super) struct Placing {
    delay: Duration,
    /// Whether the node is short of memory.
    pressure: Arc<Pressure>,
    /// Flows with a big value in memory, each once, by when it was noted.
    waiting: VecDeque<(Instant, Key)>,
    noted: HashSet<Key, foldhash::fast::RandomState>,
    /// The slots on their way, by Flow.
    sent: Map<Key, [bool; 3]>,
}

impl Placing {
    pub(super) fn new(delay: Duration) -> Self {
        Self {
            delay,
            pressure: Arc::default(),
            waiting: VecDeque::new(),
            noted: HashSet::default(),
            sent: Map::default(),
        }
    }

    pub(super) const fn delay(&self) -> Duration {
        self.delay
    }

    pub(super) fn pressure(&self) -> Arc<Pressure> {
        Arc::clone(&self.pressure)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }

    pub(super) fn note(&mut self, key: &Key) {
        if self.noted.insert(key.clone()) {
            self.waiting.push_back((Instant::now(), key.clone()));
        }
    }

    /// The latest a Flow was noted whose wait is over by now; `None` when
    /// none can be.
    pub(super) fn waited(&self) -> Option<Instant> {
        let now = Instant::now();
        if self.pressure.short(Resource::Memory) {
            return Some(now);
        }
        now.checked_sub(self.delay)
    }

    /// Whether a Flow noted by `noted_by` waits.
    pub(super) fn waits_since(&self, noted_by: Instant) -> bool {
        self.waiting
            .front()
            .is_some_and(|(noted, _)| *noted <= noted_by)
    }

    /// The next Flow noted by `noted_by`.
    fn next_due(&mut self, noted_by: Instant) -> Option<Key> {
        let (noted, _) = self.waiting.front()?;
        if *noted > noted_by {
            return None;
        }
        let (_, key) = self.waiting.pop_front()?;
        self.noted.remove(&key);
        Some(key)
    }
}

const fn index(slot: ValueSlot) -> usize {
    match slot {
        ValueSlot::Payload => 0,
        ValueSlot::Result => 1,
        ValueSlot::Error => 2,
    }
}

/// Whether `slot` is on its way to disk, in a Flow's slots.
fn sent_in(sent: [bool; 3], slot: ValueSlot) -> bool {
    sent.get(index(slot)).copied().unwrap_or_default()
}

/// Marks `slot` on its way to disk, or not, in a Flow's slots.
fn mark(sent: &mut [bool; 3], slot: ValueSlot, on: bool) {
    if let Some(flag) = sent.get_mut(index(slot)) {
        *flag = on;
    }
}

/// Whether a Flow's values may go to disk while it stays in memory: a
/// finished one goes to disk whole, and a schedule's poll reads its
/// definition every second.
fn stays(record: &WorkflowRecord) -> bool {
    !matches!(
        record.status(),
        WorkflowStatus::Completed | WorkflowStatus::Failed | WorkflowStatus::Cancelled
    ) && record.workflow_type() != SCHEDULE_TYPE.as_bytes()
}

/// A value in memory larger than any read returns inline.
fn big(value: Option<&FlowValue>) -> Option<&[u8]> {
    value.and_then(FlowValue::bytes).filter(|bytes| {
        u64::try_from(bytes.len()).is_ok_and(|length| length > DEFAULT_PAYLOAD_MAX_BYTES)
    })
}

/// Where the record's values are on disk, by slot.
fn places(record: &WorkflowRecord) -> [Option<OnDisk>; 3] {
    ValueSlot::ALL.map(|slot| record.value(slot).and_then(FlowValue::on_disk))
}

/// The record's big values in memory not on their way to disk yet.
fn unsent(record: &WorkflowRecord, sent: [bool; 3]) -> impl Iterator<Item = (ValueSlot, &[u8])> {
    ValueSlot::ALL
        .into_iter()
        .filter(move |slot| !sent_in(sent, *slot))
        .filter_map(|slot| big(record.value(slot)).map(|bytes| (slot, bytes)))
}

/// Puts the value `moved` names on disk at `place` when the record still
/// holds those bytes, holding the file with what `hold` makes.
fn put_on_disk(
    entry: &mut Entry,
    (moved, place): (&Moving, OnDisk),
    hold: impl FnOnce() -> (Arc<StoredValue>, FlowMeta),
) -> bool {
    let placed = entry
        .record
        .put_on_disk(moved.slot, place, |bytes| bytes == moved.bytes.as_slice());
    if placed {
        let (stored, defaults) = hold();
        entry
            .meta
            .get_or_insert_with(|| Box::new(defaults))
            .placed
            .set(index(moved.slot), stored);
    }
    placed
}

/// Gives `entry` the holds in `from` of the values its record still has on
/// disk where they were; the rest go when `from` does.
pub(super) fn carry(entry: &mut Entry, mut from: Holds, defaults: impl FnOnce() -> FlowMeta) {
    from.keep(places(&entry.record));
    if from.is_empty() {
        return;
    }
    let meta = entry.meta.get_or_insert_with(|| Box::new(defaults()));
    for slot in ValueSlot::ALL {
        if let Some(place) = entry.record.value(slot).and_then(FlowValue::on_disk)
            && let Some(stored) = from.take(index(slot), place)
        {
            meta.placed.set(index(slot), stored);
        }
    }
}

impl ShardState {
    /// What tells the node's shards that it is short of memory.
    pub(crate) fn pressure(&self) -> Arc<Pressure> {
        self.cold.placing.pressure()
    }

    /// The node's cold files, which count the values its Flows have there.
    pub(crate) fn value_files(&self) -> Arc<ColdStore> {
        Arc::clone(&self.cold.store)
    }

    /// Sets what tells this shard that the node is short of memory.
    pub(crate) fn share_pressure(&mut self, pressure: Arc<Pressure>) {
        self.cold.placing.pressure = pressure;
    }

    /// Before a Flow is stored: drops the holds of values it no longer has
    /// on disk, and notes it when a big value may go there.
    pub(super) fn note_values(&mut self, key: &Key, entry: &mut Entry) {
        if let Some(meta) = entry.meta.as_deref_mut()
            && !meta.placed.is_empty()
        {
            meta.placed.keep(places(&entry.record));
        }
        let record = &entry.record;
        if ValueSlot::ALL
            .iter()
            .any(|slot| big(record.value(*slot)).is_some())
            && stays(record)
        {
            self.cold.placing.note(key);
        }
    }

    /// Hands the big values noted by `noted_by` to the cold writer.
    pub(crate) fn place(&mut self, noted_by: Option<Instant>) {
        let Some(noted_by) = noted_by.filter(|_| !self.cold.placing.is_empty()) else {
            return;
        };
        let mut images = Vec::new();
        let mut moving = Vec::new();
        let room = self.cold.room();
        let mut bytes_sent = 0_usize;
        while bytes_sent < room
            && let Some(key) = self.cold.placing.next_due(noted_by)
        {
            let Some(entry) = self.records.hot_key(&key) else {
                continue;
            };
            if !stays(&entry.record) && !size::oversized(entry, self.largest) {
                continue;
            }
            let placing = &mut self.cold.placing;
            let mut sent = placing.sent.get(&key).copied().unwrap_or_default();
            for (slot, bytes) in unsent(&entry.record, sent) {
                mark(&mut sent, slot, true);
                bytes_sent = bytes_sent.saturating_add(bytes.len());
                let bytes = Arc::new(bytes.to_vec());
                images.push((VALUES, Arc::clone(&bytes)));
                moving.push((key.clone(), slot, bytes));
            }
            if sent.iter().any(|sent| *sent) {
                placing.sent.insert(key, sent);
            }
        }
        if images.is_empty() {
            return;
        }
        let deliver = self.cold.sending(bytes_sent);
        self.cold.queue.send(ColdBatch {
            images,
            done: Box::new(move |result| {
                // Not written: the values stay in memory.
                let mut locations = result.map(Vec::into_iter).ok();
                let moved = moving
                    .into_iter()
                    .map(|(key, slot, bytes)| Moving {
                        key,
                        slot,
                        bytes,
                        location: locations.as_mut().and_then(Iterator::next),
                    })
                    .collect();
                deliver(Answer::Placed(moved));
            }),
        });
    }

    /// Turns values whose bytes are durable into places on disk; a value
    /// no longer held as it was gives its hold back.
    pub(super) fn settle_placed(&mut self, moved: Vec<Moving>) {
        let defaults = self.defaults();
        for moved in moved {
            self.answered_placed(&moved);
            let Some(location) = moved.location else {
                continue;
            };
            let place = OnDisk {
                file: location.file,
                offset: location.offset,
                length: location.length,
            };
            let files = Arc::clone(&self.cold.files);
            let make = || {
                let stored = StoredValue::new((place.file, place.offset, place.length), files);
                (Arc::new(stored), defaults.clone())
            };
            let placed = self
                .records
                .hot_mut_key(&moved.key)
                .is_some_and(|entry| put_on_disk(entry, (&moved, place), make));
            if !placed {
                drop(self.cold.store.release(location.file, 1));
            }
        }
    }

    /// A value handed to the writer is no longer on its way.
    fn answered_placed(&mut self, moved: &Moving) {
        let placing = &mut self.cold.placing;
        let Some(sent) = placing.sent.get_mut(&moved.key) else {
            return;
        };
        mark(sent, moved.slot, false);
        if sent.iter().all(|sent| !sent) {
            placing.sent.remove(&moved.key);
        }
    }

    /// Holds the files of the values a Flow restored from a snapshot has on
    /// disk, as their places name them.
    pub(super) fn hold_placed(&self, record: &WorkflowRecord, meta: &mut Option<Box<FlowMeta>>) {
        let places = places(record);
        if places.iter().all(Option::is_none) {
            return;
        }
        let defaults = self.defaults();
        let meta = meta.get_or_insert_with(|| Box::new(defaults));
        for (slot, place) in places.into_iter().enumerate() {
            if let Some(place) = place {
                self.cold.store.hold(place.file, 1);
                let stored = StoredValue::new(
                    (place.file, place.offset, place.length),
                    Arc::clone(&self.cold.files),
                );
                meta.placed.set(slot, Arc::new(stored));
            }
        }
    }

    /// The Flow under `partition` and `id`, for a logged after-image that
    /// names what it has: from its cold image when this member has the
    /// finished Flow on disk already, since demotion is each member's own and
    /// the leader may still have held it.
    pub(super) fn current(&self, (partition, id): (&Partition, &[u8])) -> Option<Found<'_>> {
        let key = flow_key(partition.clone(), id.to_vec());
        Some(match self.records.get(&key)? {
            Placed::Hot(entry) | Placed::Warm(entry) => {
                Found::Held(&entry.record, entry.meta.as_deref())
            }
            Placed::Cold(stub) => {
                let entry = self.load(partition, stub).ok()?;
                Found::Loaded(Box::new((entry.record, entry.meta)))
            }
        })
    }

    /// What that Flow has in `slot`.
    #[cfg(test)]
    fn current_value(&self, key: (&Partition, &[u8]), slot: ValueSlot) -> Option<FlowValue> {
        self.current(key)?.record().value(slot).cloned()
    }
}
