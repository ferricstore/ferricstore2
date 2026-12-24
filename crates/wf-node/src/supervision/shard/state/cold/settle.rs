//! The end of a shard round for finished Flows (ADR-016): images go to the
//! cold writer, and its answers turn Flows into stubs.

use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use wf_application::commands::flow::schedule::SCHEDULE_TYPE;
use wf_domain::workflow::FlowValue;
use wf_storage::cold::{ColdStore, Location, PackedColdBatch, checksum};

use super::super::super::image::{self, Kept};
use super::super::super::inbox::ShardInbox;
use super::super::{Entry, Key, ShardState};
use super::{Answer, HOUR_MS, Stub, values};

fn value_encoded_len(value: Option<&FlowValue>) -> usize {
    match value {
        None => 1,
        Some(value) => value.len().saturating_add(5),
    }
}

/// Appends one pre-framed cold record directly into `out`: 8-byte cold header
/// (`[u32_be image_len][u32_be crc32]`) followed by the record's after-image
/// without history (`u32` length + bytes) and packed history (`count`, `last`,
/// bytes). Computing CRC32 here parallelizes checksum work across shard
/// threads so `wf-cold` writes contiguous runs with zero per-record checksums.
/// Returns the unframed `image_len`, truncating `out` on failure.
fn encode_framed_image_into(
    out: &mut Vec<u8>,
    key: &Key,
    entry: &Entry,
    store: &ColdStore,
) -> Option<u32> {
    let record = &entry.record;
    let estimated = 136_usize
        .saturating_add(key.0.name().len())
        .saturating_add(key.1.len())
        .saturating_add(record.workflow_type().len())
        .saturating_add(record.state().len())
        .saturating_add(record.run_state().map_or(0, <[u8]>::len))
        .saturating_add(value_encoded_len(record.payload()))
        .saturating_add(value_encoded_len(record.result()))
        .saturating_add(value_encoded_len(record.error()))
        .saturating_add(entry.history.packed_estimate())
        .saturating_add(if entry.meta.is_some() { 128 } else { 0 });
    let frame_start = out.len();
    out.reserve(estimated);
    // Reserve 8-byte cold header + 4-byte after-image length prefix.
    out.extend_from_slice(&[0_u8; 12]);
    let image_start = frame_start.checked_add(8)?;
    let record_start = image_start.checked_add(4)?;
    let encoded = image::encode_record(
        out,
        &key.0,
        &key.1,
        entry.priority,
        (record, entry.meta.as_deref(), None),
        Kept::All(store),
    );
    if encoded.is_none() {
        out.truncate(frame_start);
        return None;
    }
    let record_len = out.len().checked_sub(record_start)?;
    let Ok(record_u32) = u32::try_from(record_len) else {
        out.truncate(frame_start);
        return None;
    };
    if let Some(slot) = out.get_mut(image_start..record_start) {
        slot.copy_from_slice(&record_u32.to_be_bytes());
    }
    entry.history.encode_packed_into(out);
    let image_len = out.len().checked_sub(image_start)?;
    let Ok(len) = u32::try_from(image_len) else {
        out.truncate(frame_start);
        return None;
    };
    let crc = out.get(image_start..).map(checksum)?;
    let [l0, l1, l2, l3] = len.to_be_bytes();
    let [c0, c1, c2, c3] = crc.to_be_bytes();
    if let Some(header) = out.get_mut(frame_start..image_start) {
        header.copy_from_slice(&[l0, l1, l2, l3, c0, c1, c2, c3]);
    }
    Some(len)
}

/// A stub from already-interned `(flow_type, state)` ids; none when the
/// file or offset of `loc` does not fit the stub's 32 bits (ADR-026).
pub(super) fn stub_with_ids(
    loc: Location,
    (flow_type, state): (u32, u32),
    (updated_at, sequence, priority, removal): (u64, u64, u8, u64),
    (history, values): (u64, u64),
) -> Option<Stub> {
    let (Ok(file), Ok(offset)) = (u32::try_from(loc.file), u32::try_from(loc.offset)) else {
        return None;
    };
    Some(Stub {
        file,
        offset,
        length: loc.length,
        flow_type,
        state,
        updated_at,
        sequence,
        priority,
        removal,
        history: u32::try_from(history).unwrap_or(u32::MAX),
        values: u32::try_from(values).unwrap_or(u32::MAX),
        listed: false,
    })
}

/// A finished Flow's packed metadata: `(removal_hour, image_len)`, version,
/// and removal time.
type Encoded = ((u64, u32), u64, u64);

/// A durable image of a Flow that finished, as the writer thread answers.
pub(in super::super) struct Ack {
    pub(in super::super) key: Key,
    pub(in super::super) version: u64,
    pub(in super::super) location: Location,
    pub(in super::super) removal: u64,
}

fn make_stub(
    retention_ms: u64,
    (version, location, removal): (u64, Location, u64),
    entry: &super::super::Entry,
) -> Option<Stub> {
    let matches = entry.record.version() == version
        && super::super::retention::removal_slot_of(retention_ms, entry).map(|(until, _)| until)
            == Some(removal);
    if !matches {
        return None;
    }
    stub_with_ids(
        location,
        (entry.type_id, entry.state_id),
        (
            entry.record.updated_at().get(),
            entry.sequence,
            entry.priority,
            removal,
        ),
        (u64::from(entry.history.len()), u64::from(values(entry))),
    )
}

impl ShardState {
    /// Whether this shard has any pending warm entries, cold acks, demotions,
    /// kept-version spills, or big-value placements to settle at round end.
    pub(crate) fn needs_cool(&self) -> bool {
        self.records.has_warm()
            || self.cold.in_flight > 0
            || !self.cold.demote.is_empty()
            || !self.cold.kept.is_empty()
            || !self.cold.placing.is_empty()
    }

    /// Ends a round: Flows loaded and left unchanged go back to their
    /// stubs, Flows whose images are durable become stubs, Flows that
    /// turned terminal go to the cold writer, and so do the kept versions
    /// of running Flows over the budget (ADR-016 phase D). Big values go
    /// once they waited the node's delay (ADR-029).
    pub(crate) fn cool(&mut self) {
        self.cool_noted_by(self.cold.placing.waited());
    }

    /// [`Self::cool`], with the big values noted by `noted_by`, however long
    /// they waited: replay's go by how much log came after them (ADR-054).
    pub(crate) fn cool_noted_by(&mut self, noted_by: Option<Instant>) {
        self.records.unwarm();
        while let Ok(held) = self.cold.acks.1.try_recv() {
            self.cold.in_flight = self.cold.in_flight.saturating_sub(1);
            self.answered(held);
        }
        self.spill();
        self.place(noted_by);
        if self.cold.demote.is_empty() {
            return;
        }
        let mut demoted = std::mem::take(&mut self.cold.demote);
        let per_item = self.cold.last_bytes_per_item.clamp(256, 8_192);
        let mut bytes = Vec::with_capacity(demoted.len().saturating_mul(per_item));
        let mut items = Vec::with_capacity(demoted.len());
        let mut pending = Vec::with_capacity(demoted.len());
        for key in demoted.drain(..) {
            if let Some((hour_len, version, removal)) = self.encode_cold_into(&mut bytes, &key) {
                items.push(hour_len);
                pending.push((key, version, removal));
            }
        }
        if demoted.capacity() <= 4096 {
            self.cold.demote = demoted;
        }
        if items.is_empty() {
            return;
        }
        if let Some(avg) = bytes.len().checked_div(items.len()) {
            self.cold.last_bytes_per_item = avg.saturating_add(avg >> 2).clamp(256, 8_192);
        }
        let sender = self.cold.acks.0.clone();
        let wake = self.cold.wake.clone();
        let store = Arc::clone(&self.cold.store);
        self.cold.in_flight = self.cold.in_flight.saturating_add(1);
        self.cold.queue.send_framed(PackedColdBatch {
            bytes,
            items,
            done: Box::new(move |result| {
                let acks = match result {
                    Ok(locations) => pending
                        .into_iter()
                        .zip(locations)
                        .map(|((key, version, removal), location)| Ack {
                            key,
                            version,
                            location,
                            removal,
                        })
                        .collect(),
                    // Not written: the Flows stay in memory.
                    Err(_) => Vec::new(),
                };
                deliver_answer(&sender, wake, store, Answer::Cold(acks));
            }),
        });
    }

    /// Waits until every batch sent is answered, for at most `limit`, and
    /// applies the answers; replay ends with this so its restart sees the
    /// same split as before.
    pub(crate) fn settle_cold(&mut self, limit: Duration) {
        if self.cold.in_flight > 0 {
            self.cold.queue.flush();
        }
        let deadline = Instant::now().checked_add(limit);
        while self.cold.in_flight > 0 {
            let left = deadline.map_or(Duration::ZERO, |deadline| {
                deadline.saturating_duration_since(Instant::now())
            });
            let Ok(held) = self.cold.acks.1.recv_timeout(left) else {
                break;
            };
            self.cold.in_flight = self.cold.in_flight.saturating_sub(1);
            self.answered(held);
        }
    }

    fn answered(&mut self, held: HeldAnswer) {
        let Some(answer) = held.take() else {
            return;
        };
        match answer {
            Answer::Cold(acks) => self.settle(acks),
            Answer::Kept(moved) => self.settle_kept(moved),
            Answer::Placed(moved) => self.settle_placed(moved),
        }
    }

    fn encode_cold_into(&self, out: &mut Vec<u8>, key: &Key) -> Option<Encoded> {
        let entry = self.records.hot_key(key)?;
        // Schedules stay in memory: the poll reads them every second.
        if entry.record.workflow_type() == SCHEDULE_TYPE.as_bytes() {
            return None;
        }
        let (removal, _) = self.removal_slot(entry)?;
        let len = encode_framed_image_into(out, key, entry, &self.cold.store)?;
        Some(((removal / HOUR_MS, len), entry.record.version(), removal))
    }

    /// Emits a `tracing::warn!` at most once per cold file when a stub
    /// location exceeds 32-bit bounds (ADR-026). Returns `true` when this call
    /// emitted the warning.
    pub(in super::super) fn warn_overflow_once(&mut self, location: Location) -> bool {
        const MAX_TRACKED_OVERFLOW_FILES: usize = 1_024;
        if self.cold.warned_overflow_files.len() >= MAX_TRACKED_OVERFLOW_FILES
            || !self.cold.warned_overflow_files.insert(location.file)
        {
            return false;
        }
        tracing::warn!(
            file = location.file,
            offset = location.offset,
            "cold stub location exceeds u32 bounds; keeping affected Flows hot"
        );
        true
    }

    /// Turns Flows whose images are durable into stubs; a Flow changed
    /// since keeps memory and its image is dropped.
    fn settle(&mut self, acks: Vec<Ack>) {
        self.reserve_listed(acks.len());
        self.records.reserve_stubs(acks.len());
        let retention_ms = self.retention_ms;
        let listing = self.tracks_fresh_stubs();
        let mut releases: Vec<(u64, u64)> = Vec::new();
        for ack in acks {
            let Ack {
                key,
                version,
                location,
                removal,
            } = ack;
            if u32::try_from(location.file).is_err() || u32::try_from(location.offset).is_err() {
                let _ = self.warn_overflow_once(location);
                add_release(&mut releases, location.file);
                continue;
            }
            let listed_key = listing.then(|| key.clone());
            let demoted = self.records.demote_if(key, |entry| {
                make_stub(retention_ms, (version, location, removal), entry)
            });
            match (demoted, listed_key) {
                (true, Some(key)) => self.listed(key),
                (true, None) => {}
                (false, _) => add_release(&mut releases, location.file),
            }
        }
        if !releases.is_empty() {
            drop(self.cold.store.release_batch(&releases));
        }
        self.records.shrink_hot();
    }
}

pub(in super::super) fn add_release(releases: &mut Vec<(u64, u64)>, file: u64) {
    if let Some((_, count)) = releases.iter_mut().find(|(id, _)| *id == file) {
        *count = count.saturating_add(1);
    } else {
        releases.push((file, 1));
    }
}

fn release_answer(store: &ColdStore, answer: Answer) {
    let mut releases = Vec::new();
    match answer {
        Answer::Cold(acks) => {
            for ack in acks {
                add_release(&mut releases, ack.location.file);
            }
        }
        Answer::Kept(moved) => {
            for location in moved.into_iter().filter_map(|item| item.location) {
                add_release(&mut releases, location.file);
            }
        }
        Answer::Placed(moved) => {
            for location in moved.into_iter().filter_map(|item| item.location) {
                add_release(&mut releases, location.file);
            }
        }
    }
    if !releases.is_empty() {
        drop(store.release_batch(&releases));
    }
}

/// An [`Answer`] that releases its cold-store holds on drop unless taken by
/// its shard, preventing refcount leaks if the shard drops its receiver with
/// buffered answers unread.
pub(in super::super) struct HeldAnswer {
    store: Arc<ColdStore>,
    answer: Option<Answer>,
}

impl HeldAnswer {
    pub(in super::super) fn new(store: Arc<ColdStore>, answer: Answer) -> Self {
        Self {
            store,
            answer: Some(answer),
        }
    }

    pub(in super::super) fn take(mut self) -> Option<Answer> {
        self.answer.take()
    }
}

impl Drop for HeldAnswer {
    fn drop(&mut self) {
        if let Some(answer) = self.answer.take() {
            release_answer(&self.store, answer);
        }
    }
}

/// Sends a completed cold batch answer back to its shard wrapped in a
/// [`HeldAnswer`] so any dropped or unread answer releases its cold holds.
pub(in super::super) fn deliver_answer(
    sender: &mpsc::Sender<HeldAnswer>,
    wake: Option<Arc<ShardInbox>>,
    store: Arc<ColdStore>,
    answer: Answer,
) {
    if sender.send(HeldAnswer::new(store, answer)).is_ok()
        && let Some(inbox) = wake
    {
        inbox.wake_cold();
    }
}
