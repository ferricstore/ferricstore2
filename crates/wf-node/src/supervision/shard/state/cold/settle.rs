//! The end of a shard round for finished Flows (ADR-016): images go to the
//! cold writer, and its answers turn Flows into stubs.

use std::time::Duration;

use wf_application::commands::flow::schedule::SCHEDULE_TYPE;
use wf_domain::workflow::FlowValue;
use wf_storage::cold::{ColdBatch, ColdStore, Location};

use super::super::super::image::{self, Kept};
use super::super::records::Placed;
use super::super::{Entry, Key, ShardState};
use super::{Answer, HOUR_MS, Stub, values};

fn value_encoded_len(value: Option<&FlowValue>) -> usize {
    match value {
        None => 1,
        Some(value) => value
            .bytes()
            .map_or(32, |bytes| bytes.len().saturating_add(5)),
    }
}

/// A cold image: the record's after-image without history, as a `u32`
/// length and bytes, then the packed history as it is in memory (event
/// count and newest offset as `u32`, then its bytes), encoded directly into
/// one pre-sized buffer without intermediate copies or reallocations.
fn encode_image(key: &Key, entry: &Entry, store: &ColdStore) -> Option<Vec<u8>> {
    let (packed, count, last) = entry.history.packed();
    let record = &entry.record;
    let estimated = 128_usize
        .saturating_add(key.0.name().len())
        .saturating_add(key.1.len())
        .saturating_add(record.workflow_type().len())
        .saturating_add(record.state().len())
        .saturating_add(record.run_state().map_or(0, <[u8]>::len))
        .saturating_add(value_encoded_len(record.payload()))
        .saturating_add(value_encoded_len(record.result()))
        .saturating_add(value_encoded_len(record.error()))
        .saturating_add(packed.len())
        .saturating_add(if entry.meta.is_some() { 128 } else { 0 });
    let mut out = Vec::with_capacity(estimated);
    out.extend_from_slice(&[0_u8; 4]);
    image::encode_record(
        &mut out,
        &key.0,
        &key.1,
        entry.priority,
        (record, entry.meta.as_deref(), None),
        Kept::All(store),
    )?;
    let record_len = out.len().checked_sub(4)?;
    let prefix = u32::try_from(record_len).ok()?.to_be_bytes();
    out.get_mut(..4)?.copy_from_slice(&prefix);
    out.extend_from_slice(&count.to_be_bytes());
    out.extend_from_slice(&last.to_be_bytes());
    out.extend_from_slice(packed);
    Some(out)
}

/// A stub from already-interned `(flow_type, state)` ids.
pub(super) fn stub_with_ids(
    loc: Location,
    (flow_type, state): (u32, u32),
    (updated_at, sequence, priority, removal): (u64, u64, u8, u64),
    (history, values): (u64, u64),
) -> Stub {
    Stub {
        file: loc.file,
        offset: loc.offset,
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
    }
}

/// A finished Flow's image for the writer (its removal hour and bytes),
/// its version and its removal time.
type Encoded = ((u64, std::sync::Arc<Vec<u8>>), u64, u64);

/// A durable image of a Flow that finished, as the writer thread answers.
pub(in super::super) struct Ack {
    key: Key,
    version: u64,
    location: Location,
    removal: u64,
}

fn make_stub(retention_ms: u64, ack: &Ack, entry: &super::super::Entry) -> Option<Stub> {
    let matches = entry.record.version() == ack.version
        && super::super::retention::removal_slot_of(retention_ms, entry).map(|(until, _)| until)
            == Some(ack.removal);
    matches.then(|| {
        stub_with_ids(
            ack.location,
            (entry.type_id, entry.state_id),
            (
                entry.record.updated_at().get(),
                entry.sequence,
                entry.priority,
                ack.removal,
            ),
            (u64::from(entry.history.len()), u64::from(values(entry))),
        )
    })
}

impl ShardState {
    /// Ends a round: Flows loaded and left unchanged go back to their
    /// stubs, Flows whose images are durable become stubs, Flows that
    /// turned terminal go to the cold writer, and so do the kept versions
    /// of running Flows over the budget (ADR-016 phase D).
    pub(crate) fn cool(&mut self) {
        self.records.unwarm();
        while let Ok(answer) = self.cold.acks.1.try_recv() {
            self.cold.in_flight = self.cold.in_flight.saturating_sub(1);
            self.answered(answer);
        }
        self.spill();
        self.place();
        let mut demoted = std::mem::take(&mut self.cold.demote);
        let mut images = Vec::with_capacity(demoted.len());
        let mut pending = Vec::with_capacity(demoted.len());
        for key in demoted.drain(..) {
            if let Some((hour_image, version, removal)) = self.encode_cold(&key) {
                images.push(hour_image);
                pending.push((key, version, removal));
            }
        }
        if demoted.capacity() <= 4096 {
            self.cold.demote = demoted;
        }
        if images.is_empty() {
            return;
        }
        let sender = self.cold.acks.0.clone();
        self.cold.in_flight = self.cold.in_flight.saturating_add(1);
        self.cold.queue.send(ColdBatch {
            images,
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
                // A stopped shard no longer needs its answer.
                drop(sender.send(Answer::Cold(acks)));
            }),
        });
    }

    /// Waits until every batch sent is answered, for at most `limit`, and
    /// applies the answers; replay ends with this so its restart sees the
    /// same split as before.
    pub(crate) fn settle_cold(&mut self, limit: Duration) {
        let deadline = std::time::Instant::now().checked_add(limit);
        while self.cold.in_flight > 0 {
            let left = deadline.map_or(Duration::ZERO, |deadline| {
                deadline.saturating_duration_since(std::time::Instant::now())
            });
            match self.cold.acks.1.recv_timeout(left) {
                Ok(answer) => {
                    self.cold.in_flight = self.cold.in_flight.saturating_sub(1);
                    self.answered(answer);
                }
                Err(_) => break,
            }
        }
    }

    fn answered(&mut self, answer: Answer) {
        match answer {
            Answer::Cold(acks) => self.settle(acks),
            Answer::Kept(moved) => self.settle_kept(moved),
            Answer::Placed(moved) => self.settle_placed(moved),
        }
    }

    fn encode_cold(&self, key: &Key) -> Option<Encoded> {
        let Some(Placed::Hot(entry)) = self.records.get(key) else {
            return None;
        };
        // Schedules stay in memory: the poll reads them every second.
        if entry.record.workflow_type() == SCHEDULE_TYPE.as_bytes() {
            return None;
        }
        let (removal, _) = self.removal_slot(entry)?;
        let bytes = encode_image(key, entry, &self.cold.store)?;
        Some((
            (removal / HOUR_MS, std::sync::Arc::new(bytes)),
            entry.record.version(),
            removal,
        ))
    }

    /// Turns Flows whose images are durable into stubs; a Flow changed
    /// since keeps memory and its image is dropped.
    fn settle(&mut self, acks: Vec<Ack>) {
        self.reserve_listed(acks.len());
        let retention_ms = self.retention_ms;
        for ack in acks {
            let demoted = self.records.demote_if(ack.key.clone(), |entry| {
                make_stub(retention_ms, &ack, entry)
            });
            if demoted {
                self.listed(ack.key);
            } else {
                drop(self.cold.store.release(ack.location.file, 1));
            }
        }
    }
}
