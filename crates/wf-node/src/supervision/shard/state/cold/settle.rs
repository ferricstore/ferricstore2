//! The end of a shard round for finished Flows (ADR-016): images go to the
//! cold writer, and its answers turn Flows into stubs.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use wf_application::commands::flow::schedule::SCHEDULE_TYPE;
use wf_consensus::group::LISTS;
use wf_domain::workflow::FlowValue;
use wf_storage::cold::{ColdStore, Location, PackedColdBatch, checksum};

use super::super::super::image::{self, Kept};
use super::super::{Entry, Key, ShardState, size};
use super::answer::{Answer, HeldAnswer, add_release};
use super::listed::Mark;
use super::{HOUR_MS, Stub, form, values};

/// The keys a list of Flows that finished keeps room for once it is empty.
const KEPT_ROOM: usize = 4_096;

fn value_encoded_len(value: Option<&FlowValue>) -> usize {
    match value {
        None => 1,
        Some(value) => value.len().saturating_add(5),
    }
}

/// Appends one pre-framed cold record directly into `out`: 8-byte cold header
/// (`[u32_be image_len][u32_be crc32]`) followed by the record's after-image
/// without history (`u32` length + bytes) and its history ([`form`]), the lists
/// its events share once when it `shares` them. The CRC32 is computed here, on
/// the shards' threads. Returns `image_len`, truncating `out` on failure.
fn encode_framed_image_into(
    out: &mut Vec<u8>,
    key: &Key,
    entry: &Entry,
    (store, shares): (&ColdStore, bool),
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
        .saturating_add(entry.history.estimate(shares))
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
    if form::encode(out, &entry.history, shares).is_none() {
        out.truncate(frame_start);
        return None;
    }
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

/// The image of a Flow that is not on disk, as its cold file would have it.
pub(in super::super) fn image_of(
    key: &Key,
    entry: &Entry,
    (store, level): (&ColdStore, u16),
) -> Option<Vec<u8>> {
    let mut framed = Vec::new();
    let form = (store, entry.history.shares(level));
    encode_framed_image_into(&mut framed, key, entry, form)?;
    Some(framed.split_off(8))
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
        mark: Mark::NEW,
        restored: false,
    })
}

/// A finished Flow's packed metadata: `(removal_hour, image_len)` and whether
/// its image has a form of [`LISTS`], its version and removal time.
type Encoded = (((u64, u32), bool), u64, u64);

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
            self.answered(held);
        }
        self.send_noted_by(noted_by);
    }

    /// Hands to the cold writer what waits to go to disk, as much as there is
    /// room for on the way: each byte is held twice until it is there, so the
    /// rest waits in its Flows.
    fn send_noted_by(&mut self, noted_by: Option<Instant>) {
        self.demote();
        self.spill();
        self.place(noted_by);
    }

    /// Sends the Flows that turned terminal; one too large for an image stays,
    /// and what it holds goes to disk value by value (ADR-055).
    fn demote(&mut self) {
        let room = self.cold.room();
        if self.cold.demote.is_empty() || room == 0 {
            return;
        }
        let per_item = self.cold.last_bytes_per_item.clamp(256, 8_192);
        let waiting = self.cold.demote.len();
        let mut bytes = Vec::with_capacity(waiting.saturating_mul(per_item).min(room));
        let fit = room
            .checked_div(per_item)
            .map_or(waiting, |fit| waiting.min(fit));
        let mut items = Vec::with_capacity(fit);
        let mut pending = Vec::with_capacity(fit);
        let mut shared = false;
        while bytes.len() < room
            && let Some(key) = self.cold.demote.pop_front()
        {
            let Some(entry) = self.records.hot_key(&key) else {
                continue;
            };
            if size::oversized(entry, self.largest) {
                self.cold.placing.note(&key);
                self.cold.kept.push(key);
                continue;
            }
            if let Some(((hour_len, shares), version, removal)) =
                self.encode_cold_into(&mut bytes, &key, entry)
            {
                shared |= shares;
                items.push(hour_len);
                pending.push((key, version, removal));
            }
        }
        if self.cold.demote.is_empty() && self.cold.demote.capacity() > KEPT_ROOM {
            self.cold.demote = VecDeque::new();
        }
        if items.is_empty() {
            return;
        }
        if shared {
            self.stored_at(LISTS);
        }
        if let Some(avg) = bytes.len().checked_div(items.len()) {
            self.cold.last_bytes_per_item = avg.saturating_add(avg >> 2).clamp(256, 8_192);
        }
        let deliver = self.cold.sending(bytes.len());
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
                deliver(Answer::Cold(acks));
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
            self.answered(held);
        }
    }

    /// [`Self::settle_cold`], until what found no room on the way followed the
    /// others: finished Flows, replaced versions, and the big values noted by
    /// `noted_by`.
    pub(crate) fn settle_noted_by(&mut self, noted_by: Option<Instant>, limit: Duration) {
        loop {
            self.settle_cold(limit);
            let waits = !self.cold.demote.is_empty()
                || !self.cold.kept.is_empty()
                || noted_by.is_some_and(|by| self.cold.placing.waits_since(by));
            if self.cold.in_flight > 0 || !waits {
                return;
            }
            self.send_noted_by(noted_by);
        }
    }

    fn answered(&mut self, held: HeldAnswer) {
        self.cold.in_flight = self.cold.in_flight.saturating_sub(1);
        self.cold.sending = self.cold.sending.saturating_sub(held.bytes());
        let Some(answer) = held.take() else {
            return;
        };
        match answer {
            Answer::Cold(acks) => self.settle(acks),
            Answer::Kept(moved) => self.settle_kept(moved),
            Answer::Placed(moved) => self.settle_placed(moved),
        }
    }

    fn encode_cold_into(&self, out: &mut Vec<u8>, key: &Key, entry: &Entry) -> Option<Encoded> {
        // Schedules stay in memory: the poll reads them every second.
        if entry.record.workflow_type() == SCHEDULE_TYPE.as_bytes() {
            return None;
        }
        let (removal, _) = self.removal_slot(entry)?;
        let shares = entry.history.shares(self.active_level());
        let form = (&*self.cold.store, shares);
        let len = encode_framed_image_into(out, key, entry, form)?;
        Some((
            ((removal / HOUR_MS, len), shares),
            entry.record.version(),
            removal,
        ))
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
        let retention_ms = self.retention_ms;
        let listing = self.tracks_fresh_stubs();
        let mut releases: Vec<(u64, u64)> = Vec::new();
        for ack in acks {
            let (key, version, location, removal) =
                (ack.key, ack.version, ack.location, ack.removal);
            if u32::try_from(location.file).is_err() || u32::try_from(location.offset).is_err() {
                let _ = self.warn_overflow_once(location);
                add_release(&mut releases, location.file);
                continue;
            }
            let listed_key = listing.then(|| key.clone());
            let mut ends = (removal, 0);
            let demoted = self.records.demote_if(key, |entry| {
                ends.1 = entry.sequence;
                make_stub(retention_ms, (version, location, removal), entry)
            });
            if !demoted {
                add_release(&mut releases, location.file);
                continue;
            }
            self.removals.on_disk(&ends, location.length);
            if let Some(key) = listed_key {
                self.listed(key);
            }
        }
        if !releases.is_empty() {
            drop(self.cold.store.release_batch(&releases));
        }
        self.records.shrink_hot();
    }
}
