//! The cold writer thread (ADR-016): shards hand it each round's images;
//! it appends incoming batches into open cold writers, coalesces `sync_data`
//! across a short window or byte threshold, then answers each batch with the
//! images' locations, so no shard thread waits on a file.

mod round;
#[cfg(test)]
mod tests;
mod writers;

use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use round::{PendingHolds, append_batch, sync_round, wall_hour};
use writers::Writers;

use super::{ColdStore, Location};

/// Maximum time `wf-cold` waits to coalesce additional finished Flows into
/// one `sync_data` round before flushing (ADR-016).
const COALESCE_WAIT: Duration = Duration::from_millis(120);
/// Byte threshold at which `wf-cold` syncs immediately without waiting for
/// [`COALESCE_WAIT`], bounding in-flight cold images across the node.
const COALESCE_BYTES: usize = 16 * 1024 * 1024;
/// Maximum queued shard batches coalesced into one cold sync round.
const COALESCE_BATCHES: usize = 8_192;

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
pub(super) type Done = Box<dyn FnOnce(io::Result<Vec<Location>>) + Send>;

pub(super) enum QueuedBatch {
    Shared(ColdBatch),
    Packed(PackedColdBatch),
    /// Same layout as [`PackedColdBatch`], except each record in `bytes` is
    /// pre-framed with its 8-byte `[u32_be image_len][u32_be crc32]` header on
    /// the calling shard thread so `wf-cold` skips per-image CRC32 and copies.
    Framed(PackedColdBatch),
}

enum Message {
    Batch(QueuedBatch),
    Flush,
}

impl QueuedBatch {
    fn byte_len(&self) -> usize {
        match self {
            Self::Shared(batch) => batch
                .images
                .iter()
                .fold(0_usize, |acc, (_, image)| acc.saturating_add(image.len())),
            Self::Packed(batch) | Self::Framed(batch) => batch.bytes.len(),
        }
    }

    fn fail(self, error: io::Error) {
        match self {
            Self::Shared(batch) => (batch.done)(Err(error)),
            Self::Packed(batch) | Self::Framed(batch) => (batch.done)(Err(error)),
        }
    }
}

/// Most bytes one cold file takes before the next starts.
pub const MAX_FILE_BYTES: u64 = 64 * 1024 * 1024;

/// The cold writer thread's queue.
pub struct ColdQueue {
    store: Arc<ColdStore>,
    sender: Option<std::sync::mpsc::Sender<Message>>,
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
        let (sender, receiver) = std::sync::mpsc::channel::<Message>();
        let writes = Arc::clone(store);
        let thread = std::thread::Builder::new()
            .name("wf-cold".into())
            .spawn(move || write_loop(&writes, &receiver, max_file_bytes))?;
        Ok(Self {
            store: Arc::clone(store),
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

    /// Queues one flat batch whose records in `bytes` are already framed with
    /// their 8-byte `[u32_be len][u32_be crc32]` headers computed on the
    /// calling shard thread; `items` lists `(removal_hour, image_len)`.
    pub fn send_framed(&self, batch: PackedColdBatch) {
        self.enqueue(QueuedBatch::Framed(batch));
    }

    /// Prompts the writer thread to write and sync everything queued so far
    /// without waiting for its coalescing window.
    pub fn flush(&self) {
        if let Some(sender) = &self.sender {
            drop(sender.send(Message::Flush));
        }
    }

    fn enqueue(&self, batch: QueuedBatch) {
        let bytes = batch.byte_len();
        self.store.sent(bytes);
        let refused = match &self.sender {
            Some(sender) => match sender.send(Message::Batch(batch)) {
                Ok(()) => None,
                Err(returned) => match returned.0 {
                    Message::Batch(batch) => Some(batch),
                    Message::Flush => None,
                },
            },
            None => Some(batch),
        };
        if let Some(batch) = refused {
            self.store.written(bytes);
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

struct RoundState<'a> {
    store: &'a Arc<ColdStore>,
    writers: &'a mut Writers,
    coalesce_bytes: usize,
    holds: &'a mut PendingHolds,
    placed: &'a mut Vec<(Done, Vec<Location>, Option<io::Error>)>,
}

impl RoundState<'_> {
    fn stage(&mut self, batch: QueuedBatch, bytes: &mut usize) {
        *bytes = bytes.saturating_add(batch.byte_len());
        self.placed
            .push(append_batch(self.store, self.writers, self.holds, batch));
    }

    fn drain_ready(
        &mut self,
        receiver: &std::sync::mpsc::Receiver<Message>,
        bytes: &mut usize,
    ) -> bool {
        while *bytes < self.coalesce_bytes && self.placed.len() < COALESCE_BATCHES {
            match receiver.try_recv() {
                Ok(Message::Batch(batch)) => self.stage(batch, bytes),
                Ok(Message::Flush) => return true,
                Err(_) => return false,
            }
        }
        false
    }

    /// Appends the next batches; how many bytes they hold, or none once the
    /// queue is closed.
    fn collect_and_stage(
        &mut self,
        receiver: &std::sync::mpsc::Receiver<Message>,
    ) -> Option<usize> {
        let first = loop {
            match receiver.recv() {
                Ok(Message::Batch(batch)) => break batch,
                Ok(Message::Flush) => {}
                Err(_) => return None,
            }
        };
        let mut bytes = 0_usize;
        self.stage(first, &mut bytes);
        let deadline = Instant::now().checked_add(COALESCE_WAIT);
        while bytes < self.coalesce_bytes && self.placed.len() < COALESCE_BATCHES {
            if self.drain_ready(receiver, &mut bytes)
                || bytes >= self.coalesce_bytes
                || self.placed.len() >= COALESCE_BATCHES
            {
                break;
            }
            let Some(remaining) =
                deadline.map(|until| until.saturating_duration_since(Instant::now()))
            else {
                break;
            };
            if remaining.is_zero() {
                break;
            }
            match receiver.recv_timeout(remaining) {
                Ok(Message::Batch(batch)) => self.stage(batch, &mut bytes),
                Ok(Message::Flush)
                | Err(
                    std::sync::mpsc::RecvTimeoutError::Timeout
                    | std::sync::mpsc::RecvTimeoutError::Disconnected,
                ) => break,
            }
        }
        Some(bytes)
    }
}

fn write_loop(
    store: &Arc<ColdStore>,
    receiver: &std::sync::mpsc::Receiver<Message>,
    max_file_bytes: u64,
) {
    let mut writers = Writers::new(max_file_bytes);
    let mut placed: Vec<(Done, Vec<Location>, Option<io::Error>)> = Vec::with_capacity(32);
    let mut holds = PendingHolds::default();
    let mut hour_cache = (wall_hour(), Instant::now());
    let coalesce_bytes = COALESCE_BYTES.min(usize::try_from(max_file_bytes).unwrap_or(usize::MAX));
    loop {
        let mut round = RoundState {
            store,
            writers: &mut writers,
            coalesce_bytes,
            holds: &mut holds,
            placed: &mut placed,
        };
        let Some(bytes) = round.collect_and_stage(receiver) else {
            break;
        };
        sync_round(
            store,
            &mut writers,
            &mut holds,
            &mut placed,
            &mut hour_cache,
            bytes,
        );
        if placed.capacity() > 1_024 {
            placed.shrink_to(256);
        }
    }
    writers.seal_all();
}
