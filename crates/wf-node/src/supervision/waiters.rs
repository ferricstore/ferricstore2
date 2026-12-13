//! The waiter thread (ADR-013): blocking claims that found nothing park here
//! until a create of a matching Flow, their earliest due time, their deadline,
//! cancellation or shutdown.
//!
//! Each `flow_type` hashes into one of 128 cache-line-padded epoch buckets
//! ([`epochs`]). Shards bump the touched bucket's epoch (`SeqCst`) after a
//! round that created or freed Flows, and only then check whether that bucket
//! has any parked claims. A claim reads its bucket's epoch before its attempt;
//! parking increments the bucket's parked count first, then compares the epoch
//! and retries at once if it moved. A create that lands between an empty
//! attempt and parking always wakes the claim, while unrelated busy queues
//! never invalidate an idle queue's epoch or wake the waiter thread.

mod board;
mod epochs;
mod extract;
mod model;
mod queues;
#[cfg(test)]
mod tests;

use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, TryRecvError};
use std::time::{Duration, Instant};

use super::shard::ShardInbox;
use board::Board;
use epochs::EpochTable;

pub(crate) use epochs::{BucketMask, hash_flow_type};
#[cfg(test)]
pub(crate) use extract::arrivals_for;
pub(crate) use extract::{arrival_buckets, arrivals_into};
pub(crate) use model::{Arrival, ArrivalCoalescer, ArrivalPartition, Message, Parked, Wake};

/// Most claims parked at once; one more is refused.
const MAX_PARKED: usize = 65_536;
/// How often parked claims are checked for cancellation.
const CANCEL_CHECK: Duration = Duration::from_millis(100);
/// How often parked idle shards are woken to sweep removals and cold acks.
const SHARD_IDLE_TICK: Duration = Duration::from_millis(250);
/// Most queued channel messages drained per loop tick before re-reading clocks.
const MAX_DRAIN_PER_TICK: usize = 256;

fn wake_idle_shards(shards: &[Arc<ShardInbox>]) {
    for shard in shards {
        shard.wake_idle();
    }
}

/// Global monotonically increasing tag allocator for removable waiters.
static NEXT_WAITER_TAG: AtomicU64 = AtomicU64::new(1);

/// The node's handle on the waiter thread, shared by shards and claims.
#[derive(Clone)]
pub(crate) struct Waiters {
    sender: Sender<Message>,
    epochs: EpochTable,
    #[cfg(test)]
    live_gauge: Arc<AtomicUsize>,
}

impl Waiters {
    pub(crate) fn new(sender: Sender<Message>, shards: usize) -> Self {
        Self {
            sender,
            epochs: EpochTable::with_shards(shards),
            #[cfg(test)]
            live_gauge: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Number of waiters currently parked on the waiter board (test-only).
    #[cfg(test)]
    pub(crate) fn live_count(&self) -> usize {
        self.live_gauge.load(Ordering::Relaxed)
    }

    /// Bucket index in `0..EPOCH_BUCKETS` for `flow_type`.
    pub(crate) fn bucket_for(flow_type: &[u8]) -> usize {
        EpochTable::bucket_index(flow_type)
    }

    /// The arrival epoch a blocking claim reads for `flow_type` before its
    /// attempt.
    pub(crate) fn epoch_for(&self, flow_type: &[u8]) -> u64 {
        self.epochs.epoch_for(flow_type)
    }

    /// Parks a claim; a stopped thread resumes it as stopped.
    pub(crate) fn park(&self, parked: Parked) {
        if let Err(returned) = self.sender.send(Message::Park(parked))
            && let Message::Park(parked) = returned.0
        {
            (parked.resume)(Wake::Stopped);
        }
    }

    /// Parks a claim tagged for O(1) eviction via [`Self::remove`].
    pub(crate) fn park_removable(&self, mut parked: Parked) -> u64 {
        let mut tag = NEXT_WAITER_TAG.fetch_add(1, Ordering::Relaxed);
        if tag == 0 {
            tag = NEXT_WAITER_TAG.fetch_add(1, Ordering::Relaxed);
        }
        parked.tag = tag;
        self.park(parked);
        tag
    }

    /// Evicts a previously parked removable claim in O(1) without invoking its
    /// resume callback (no-op if already woken, expired, or removed).
    pub(crate) fn remove(&self, tag: u64) {
        if tag != 0 {
            let _stopped = self.sender.send(Message::Remove(tag));
        }
    }

    /// Called by shard `shard` after a round that created or freed Flows in
    /// `touched` buckets; `arrivals` runs only when at least one touched
    /// bucket has a parked claim.
    pub(crate) fn arrived_buckets_on(
        &self,
        shard: usize,
        touched: BucketMask,
        arrivals: impl FnOnce(BucketMask) -> Vec<Arrival>,
    ) {
        if touched.is_empty() {
            return;
        }
        let parked = self.epochs.bump_and_parked(shard, touched);
        if !parked.is_empty() {
            let items = arrivals(parked);
            if !items.is_empty() {
                // Only a stopped node has no waiter thread.
                let _stopped = self.sender.send(Message::Arrived(items));
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn arrived_buckets(
        &self,
        touched: BucketMask,
        arrivals: impl FnOnce(BucketMask) -> Vec<Arrival>,
    ) {
        self.arrived_buckets_on(0, touched, arrivals);
    }

    /// Asks the thread to resume every parked claim as stopped and exit.
    pub(crate) fn stop(&self) {
        // The thread may already be gone.
        let _stopped = self.sender.send(Message::Stop);
    }

    /// Runs the thread until [`Self::stop`], waking parked idle shards every
    /// [`SHARD_IDLE_TICK`] so shards can use timer-free `thread::park()`.
    pub(crate) fn run(&self, messages: &Receiver<Message>, shards: &[Arc<ShardInbox>]) {
        let mut checked = Instant::now();
        let mut last_shard_tick = checked;
        #[cfg(not(test))]
        let mut board = Board::new(self.epochs.clone());
        #[cfg(test)]
        let mut board =
            Board::new(self.epochs.clone()).with_live_gauge(Arc::clone(&self.live_gauge));
        loop {
            let now = Instant::now();
            board.fire(now);
            if now.saturating_duration_since(checked) >= CANCEL_CHECK {
                board.cancelled(now);
                checked = now;
            }
            if now.saturating_duration_since(last_shard_tick) >= SHARD_IDLE_TICK {
                wake_idle_shards(shards);
                last_shard_tick = now;
            }
            let until_cancel = CANCEL_CHECK.saturating_sub(now.saturating_duration_since(checked));
            let until_tick =
                SHARD_IDLE_TICK.saturating_sub(now.saturating_duration_since(last_shard_tick));
            let timeout = board
                .next_timer()
                .map_or(until_cancel, |at| at.saturating_duration_since(now))
                .min(until_cancel)
                .min(until_tick);
            let first = match messages.recv_timeout(timeout) {
                Ok(message) => message,
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => break,
            };
            let batch_now = Instant::now();
            if !handle_batch(&mut board, messages, first, batch_now) {
                break;
            }
        }
        board.stop_all();
        while let Ok(message) = messages.try_recv() {
            if let Message::Park(parked) = message {
                (parked.resume)(Wake::Stopped);
            }
        }
    }
}

/// Processes `first` and up to `MAX_DRAIN_PER_TICK - 1` immediately queued
/// messages; returns `false` on shutdown.
fn handle_batch(
    board: &mut Board,
    messages: &Receiver<Message>,
    first: Message,
    now: Instant,
) -> bool {
    if !dispatch_message(board, first, now) {
        return false;
    }
    for _ in 1..MAX_DRAIN_PER_TICK {
        match messages.try_recv() {
            Ok(message) => {
                if !dispatch_message(board, message, now) {
                    return false;
                }
            }
            Err(TryRecvError::Empty) => break,
            Err(TryRecvError::Disconnected) => return false,
        }
    }
    true
}

fn dispatch_message(board: &mut Board, message: Message, now: Instant) -> bool {
    match message {
        Message::Park(parked) => {
            board.park(parked, now);
            true
        }
        Message::Arrived(arrivals) => {
            board.arrived(&arrivals, now);
            true
        }
        Message::Remove(tag) => {
            board.remove_by_tag(tag, now);
            true
        }
        Message::Stop => false,
    }
}
