//! Writing and syncing one coalesced round of cold batches (ADR-016).

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::super::{ColdStore, ColdWriter, Location};
use super::{Done, QueuedBatch};

/// How often `wf-cold` refreshes wall-clock hour when only one writer is open.
const HOUR_CHECK_INTERVAL: Duration = Duration::from_secs(1);

pub(super) fn wall_hour() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX) / 3_600_000
        })
}

/// Batches `ColdStore::hold` counts per file within one write round so the
/// store mutex is taken once per file instead of once per image.
#[derive(Default)]
pub(super) struct PendingHolds {
    counts: Vec<(u64, u64)>,
}

impl PendingHolds {
    fn add(&mut self, file: u64) {
        self.add_many(file, 1);
    }

    fn add_many(&mut self, file: u64, count: u64) {
        if count == 0 {
            return;
        }
        if let Some((_, held)) = self.counts.iter_mut().find(|(id, _)| *id == file) {
            *held = held.saturating_add(count);
        } else {
            self.counts.push((file, count));
        }
    }

    fn flush_file(&mut self, store: &ColdStore, file: u64) {
        if let Some(index) = self.counts.iter().position(|(id, _)| *id == file) {
            let (_, count) = self.counts.swap_remove(index);
            store.hold(file, count);
        }
    }

    fn flush_all(&mut self, store: &ColdStore) {
        for (file, count) in self.counts.drain(..) {
            store.hold(file, count);
        }
    }
}

/// Releases every location in `locations`, batching counts per file.
fn release_all(store: &ColdStore, locations: &[Location]) {
    let mut counts: Vec<(u64, u64)> = Vec::new();
    for location in locations {
        if let Some((_, count)) = counts.iter_mut().find(|(id, _)| *id == location.file) {
            *count = count.saturating_add(1);
        } else {
            counts.push((location.file, 1));
        }
    }
    drop(store.release_batch(&counts));
}

/// Appends one queued batch's images into `writers`, returning its completion
/// callback, locations appended so far, and any error encountered.
pub(super) fn append_batch(
    store: &Arc<ColdStore>,
    (writers, max_file_bytes): (&mut BTreeMap<u64, ColdWriter>, u64),
    holds: &mut PendingHolds,
    batch: QueuedBatch,
) -> (Done, Vec<Location>, Option<io::Error>) {
    match batch {
        QueuedBatch::Shared(batch) => {
            let mut locations = Vec::with_capacity(batch.images.len());
            let mut failure = None;
            for (hour, image) in &batch.images {
                match append_to(store, (writers, max_file_bytes), holds, *hour, image) {
                    Ok(location) => {
                        holds.add(location.file);
                        locations.push(location);
                    }
                    Err(error) => {
                        failure = Some(error);
                        break;
                    }
                }
            }
            (batch.done, locations, failure)
        }
        QueuedBatch::Packed(batch) => {
            let mut locations = Vec::with_capacity(batch.items.len());
            let mut failure = None;
            let mut rest = batch.bytes.as_slice();
            if let Some(&(first_hour, _)) = batch.items.first()
                && let Some(writer) = writers.get_mut(&first_hour)
            {
                let needed = batch
                    .bytes
                    .len()
                    .saturating_add(batch.items.len().saturating_mul(8));
                writer.reserve(needed);
            }
            for &(hour, len) in &batch.items {
                let Ok(size) = usize::try_from(len) else {
                    failure = Some(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "packed cold image length overflows",
                    ));
                    break;
                };
                let Some((image, after)) = rest.split_at_checked(size) else {
                    failure = Some(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "packed cold batch truncated",
                    ));
                    break;
                };
                rest = after;
                match append_to(store, (writers, max_file_bytes), holds, hour, image) {
                    Ok(location) => {
                        holds.add(location.file);
                        locations.push(location);
                    }
                    Err(error) => {
                        failure = Some(error);
                        break;
                    }
                }
            }
            if failure.is_none() && !rest.is_empty() {
                failure = Some(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "packed cold batch has trailing bytes",
                ));
            }
            (batch.done, locations, failure)
        }
        QueuedBatch::Framed(batch) => append_framed(store, (writers, max_file_bytes), holds, batch),
    }
}

fn writer_for_hour<'a>(
    store: &Arc<ColdStore>,
    (writers, max_file_bytes): (&'a mut BTreeMap<u64, ColdWriter>, u64),
    holds: &mut PendingHolds,
    hour: u64,
) -> io::Result<&'a mut ColdWriter> {
    if writers
        .get(&hour)
        .is_some_and(|writer| writer.length() >= max_file_bytes)
        && let Some(full) = writers.remove(&hour)
    {
        holds.flush_file(store, full.file());
        full.seal()?;
    }
    match writers.entry(hour) {
        std::collections::btree_map::Entry::Occupied(entry) => Ok(entry.into_mut()),
        std::collections::btree_map::Entry::Vacant(entry) => Ok(entry.insert(store.writer()?)),
    }
}

fn append_framed(
    store: &Arc<ColdStore>,
    (writers, max_file_bytes): (&mut BTreeMap<u64, ColdWriter>, u64),
    holds: &mut PendingHolds,
    batch: super::PackedColdBatch,
) -> (Done, Vec<Location>, Option<io::Error>) {
    let mut locations = Vec::with_capacity(batch.items.len());
    let mut failure = None;
    let mut rest = batch.bytes.as_slice();
    let mut index = 0_usize;
    while let Some(&(hour, _)) = batch.items.get(index) {
        let writer = match writer_for_hour(store, (writers, max_file_bytes), holds, hour) {
            Ok(writer) => writer,
            Err(error) => {
                failure = Some(error);
                break;
            }
        };
        let file = writer.file();
        let mut offset = writer.length();
        let mut run_bytes = 0_usize;
        let mut run_count = 0_u64;
        let run_start = rest;
        while let Some(&(item_hour, len)) = batch.items.get(index) {
            if item_hour != hour || (run_count > 0 && offset >= max_file_bytes) {
                break;
            }
            let Some(framed_size) = usize::try_from(len)
                .ok()
                .and_then(|size| size.checked_add(8))
            else {
                failure = Some(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "framed cold image length overflows",
                ));
                break;
            };
            let Some((record, after)) = rest.split_at_checked(framed_size) else {
                failure = Some(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "framed cold batch truncated",
                ));
                break;
            };
            let header_len = record
                .split_first_chunk::<4>()
                .map(|(head, _)| u32::from_be_bytes(*head));
            if header_len != Some(len) {
                failure = Some(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "framed cold header length mismatch",
                ));
                break;
            }
            locations.push(Location {
                file,
                offset,
                length: len,
            });
            offset = offset.saturating_add(u64::from(len).saturating_add(8));
            run_bytes = run_bytes.saturating_add(framed_size);
            run_count = run_count.saturating_add(1);
            rest = after;
            index = index.saturating_add(1);
        }
        if run_bytes > 0
            && let Some(slice) = run_start.get(..run_bytes)
        {
            if let Err(error) = writer.append_preframed(slice) {
                let keep = locations
                    .len()
                    .saturating_sub(usize::try_from(run_count).unwrap_or(usize::MAX));
                locations.truncate(keep);
                failure = Some(error);
                break;
            }
            holds.add_many(file, run_count);
        }
        if failure.is_some() {
            break;
        }
    }
    if failure.is_none() && !rest.is_empty() {
        failure = Some(io::Error::new(
            io::ErrorKind::InvalidInput,
            "framed cold batch has trailing bytes",
        ));
    }
    (batch.done, locations, failure)
}

/// Syncs every open writer once, notifies every appended batch, and seals
/// writers belonging to past removal hours.
pub(super) fn sync_round(
    store: &Arc<ColdStore>,
    writers: &mut BTreeMap<u64, ColdWriter>,
    holds: &mut PendingHolds,
    placed: &mut Vec<(Done, Vec<Location>, Option<io::Error>)>,
    hour_cache: &mut (u64, Instant),
) {
    holds.flush_all(store);
    let synced = writers
        .values_mut()
        .try_for_each(ColdWriter::sync)
        .map_err(|error| error.kind());
    for (done, locations, failure) in placed.drain(..) {
        let error = match (&synced, failure) {
            (Ok(()), None) => {
                done(Ok(locations));
                continue;
            }
            (Ok(()), Some(error)) => error,
            (Err(kind), _) => io::Error::new(*kind, "cold sync failed"),
        };
        // Not handed out: nothing points at what was appended.
        release_all(store, &locations);
        done(Err(error));
    }
    if writers.is_empty() {
        return;
    }
    // Flows removed in past hours no longer join their files.
    let current = if writers.len() == 1 && hour_cache.1.elapsed() < HOUR_CHECK_INTERVAL {
        hour_cache.0
    } else {
        let now_hour = wall_hour();
        *hour_cache = (now_hour, Instant::now());
        now_hour
    };
    if writers
        .first_key_value()
        .is_some_and(|(&hour, _)| hour < current)
    {
        let past: Vec<u64> = writers.range(..current).map(|(hour, _)| *hour).collect();
        for hour in past {
            if let Some(writer) = writers.remove(&hour) {
                drop(writer.seal());
            }
        }
    }
}

fn append_to(
    store: &Arc<ColdStore>,
    (writers, max_file_bytes): (&mut BTreeMap<u64, ColdWriter>, u64),
    holds: &mut PendingHolds,
    hour: u64,
    image: &[u8],
) -> io::Result<Location> {
    if writers
        .get(&hour)
        .is_some_and(|writer| writer.length() >= max_file_bytes)
        && let Some(full) = writers.remove(&hour)
    {
        // Count held images in this file before sealing it so it is never
        // mistaken for unused.
        holds.flush_file(store, full.file());
        full.seal()?;
    }
    let writer = match writers.entry(hour) {
        std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
        std::collections::btree_map::Entry::Vacant(entry) => entry.insert(store.writer()?),
    };
    writer.append(image)
}
