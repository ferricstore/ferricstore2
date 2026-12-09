//! The cold writer thread (ADR-016): shards hand it each round's images;
//! it writes everything queued, syncs each file once, then answers each
//! batch with the images' locations, so no shard thread waits on a file.

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::{ColdStore, ColdWriter, Location};

/// How often `wf-cold` refreshes wall-clock hour when only one writer is open.
const HOUR_CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// Images to write for one shard round, with the hour of removal each
/// Flow's file is chosen by, and where the locations go once durable. An
/// image is shared, so the shard that sent it can tell whether what it
/// holds is still exactly those bytes when the answer comes.
pub struct ColdBatch {
    /// Removal hour and image, in order.
    pub images: Vec<(u64, Arc<Vec<u8>>)>,
    /// Called once with the images' locations, in order, after they are
    /// durable; or with the error that stopped them.
    pub done: Box<dyn FnOnce(io::Result<Vec<Location>>) + Send>,
}

/// Packed images for one shard round: all images concatenated in `bytes`,
/// each entry in `items` naming its `(removal_hour, byte_length)`. Avoids
/// per-image `Arc<Vec<u8>>` allocations and cross-thread frees.
pub struct PackedColdBatch {
    /// Concatenated cold images in order.
    pub bytes: Vec<u8>,
    /// Removal hour and byte length of each image, in order.
    pub items: Vec<(u64, u32)>,
    /// Called once with the images' locations, in order, after they are
    /// durable; or with the error that stopped them.
    pub done: Box<dyn FnOnce(io::Result<Vec<Location>>) + Send>,
}

/// Completion callback for a queued cold batch.
type Done = Box<dyn FnOnce(io::Result<Vec<Location>>) + Send>;

enum QueuedBatch {
    Shared(ColdBatch),
    Packed(PackedColdBatch),
}

impl QueuedBatch {
    fn fail(self, error: io::Error) {
        match self {
            Self::Shared(batch) => (batch.done)(Err(error)),
            Self::Packed(batch) => (batch.done)(Err(error)),
        }
    }
}

/// Most bytes one cold file takes before the next starts.
pub const MAX_FILE_BYTES: u64 = 64 * 1024 * 1024;

/// The cold writer thread's queue.
pub struct ColdQueue {
    sender: Option<std::sync::mpsc::Sender<QueuedBatch>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl ColdQueue {
    /// Starts the writer thread for `store`.
    ///
    /// # Errors
    /// The thread did not start.
    pub fn spawn(store: &Arc<ColdStore>) -> io::Result<Self> {
        Self::spawn_sized(store, MAX_FILE_BYTES)
    }

    /// [`Self::spawn`] with files that take at most about `max_file_bytes`.
    ///
    /// # Errors
    /// The thread did not start.
    pub fn spawn_sized(store: &Arc<ColdStore>, max_file_bytes: u64) -> io::Result<Self> {
        let (sender, receiver) = std::sync::mpsc::channel::<QueuedBatch>();
        let store = Arc::clone(store);
        let thread = std::thread::Builder::new()
            .name("wf-cold".into())
            .spawn(move || write_loop(&store, &receiver, max_file_bytes))?;
        Ok(Self {
            sender: Some(sender),
            thread: Some(thread),
        })
    }

    /// Queues one batch; its `done` gets an error when the thread is gone.
    pub fn send(&self, batch: ColdBatch) {
        self.enqueue(QueuedBatch::Shared(batch));
    }

    /// Queues one flat packed batch; its `done` gets an error when the
    /// thread is gone.
    pub fn send_packed(&self, batch: PackedColdBatch) {
        self.enqueue(QueuedBatch::Packed(batch));
    }

    fn enqueue(&self, batch: QueuedBatch) {
        let refused = match &self.sender {
            Some(sender) => sender.send(batch).err().map(|returned| returned.0),
            None => Some(batch),
        };
        if let Some(batch) = refused {
            batch.fail(io::Error::other("the cold writer stopped"));
        }
    }
}

impl Drop for ColdQueue {
    fn drop(&mut self) {
        // Closing the channel lets the thread finish what is queued.
        self.sender = None;
        if let Some(thread) = self.thread.take() {
            drop(thread.join());
        }
    }
}

fn wall_hour() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX) / 3_600_000
        })
}

/// Batches `ColdStore::hold` counts per file within one write round so the
/// store mutex is taken once per file instead of once per image.
#[derive(Default)]
struct PendingHolds {
    counts: Vec<(u64, u64)>,
}

impl PendingHolds {
    fn add(&mut self, file: u64) {
        if let Some((_, count)) = self.counts.iter_mut().find(|(id, _)| *id == file) {
            *count = count.saturating_add(1);
        } else {
            self.counts.push((file, 1));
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
    for (file, count) in counts {
        drop(store.release(file, count));
    }
}

/// Appends one queued batch's images into `writers`, returning its completion
/// callback, locations appended so far, and any error encountered.
fn append_batch(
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
    }
}

/// One round of the writer: every queued batch, one sync per file.
fn write_round(
    store: &Arc<ColdStore>,
    (writers, max_file_bytes): (&mut BTreeMap<u64, ColdWriter>, u64),
    batches: &mut Vec<QueuedBatch>,
    placed: &mut Vec<(Done, Vec<Location>, Option<io::Error>)>,
    hour_cache: &mut (u64, Instant),
) {
    placed.clear();
    placed.reserve(batches.len());
    let mut holds = PendingHolds::default();
    for batch in batches.drain(..) {
        placed.push(append_batch(
            store,
            (writers, max_file_bytes),
            &mut holds,
            batch,
        ));
    }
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

fn write_loop(
    store: &Arc<ColdStore>,
    receiver: &std::sync::mpsc::Receiver<QueuedBatch>,
    max_file_bytes: u64,
) {
    let mut writers: BTreeMap<u64, ColdWriter> = BTreeMap::new();
    let mut batches: Vec<QueuedBatch> = Vec::with_capacity(32);
    let mut placed: Vec<(Done, Vec<Location>, Option<io::Error>)> = Vec::with_capacity(32);
    let mut hour_cache = (wall_hour(), Instant::now());
    while let Ok(first) = receiver.recv() {
        batches.push(first);
        while let Ok(more) = receiver.try_recv() {
            batches.push(more);
        }
        write_round(
            store,
            (&mut writers, max_file_bytes),
            &mut batches,
            &mut placed,
            &mut hour_cache,
        );
        if batches.capacity() > 1_024 {
            batches.shrink_to(256);
        }
        if placed.capacity() > 1_024 {
            placed.shrink_to(256);
        }
    }
    for writer in std::mem::take(&mut writers).into_values() {
        drop(writer.seal());
    }
}
