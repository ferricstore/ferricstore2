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
mod coalesce;
mod epochs;
mod extract;
mod mixed;
mod model;
mod preferring;
mod queues;
#[cfg(test)]
mod tests;
mod woken;

use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, TryRecvError};
use std::time::{Duration, Instant};

use super::shard::ShardInbox;
use board::{Board, PendingWake};
use epochs::EpochTable;

pub(crate) use coalesce::ArrivalCoalescer;
pub(crate) use epochs::{BucketMask, hash_flow_type};
#[cfg(test)]
pub(crate) use extract::arrivals_for;
pub(crate) use extract::{arrival_buckets, arrivals_into};
pub(crate) use model::{Arrival, ArrivalPartition, Message, Parked, Wake};
pub(crate) use woken::Woken;

/// Most claims parked at once; one more is refused.
const MAX_PARKED: usize = 65_536;
/// How often parked claims are checked for cancellation.
const CANCEL_CHECK: Duration = Duration::from_millis(100);
/// How often parked idle shards are woken to sweep removals and cold acks.
const SHARD_IDLE_TICK: Duration = Duration::from_millis(250);
/// Most queued channel messages drained per loop tick before re-reading clocks.
const MAX_DRAIN_PER_TICK: usize = 256;
/// Shrink reusable pending-wake scratch buffer past this capacity when drained.
const MAX_IDLE_WAKE_CAP: usize = 4_096;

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

    /// Evicts a batch of removable parked claims in a single channel send.
    pub(crate) fn remove_many(&self, tags: Vec<u64>) {
        if tags.len() == 1
            && let Some(&tag) = tags.first()
        {
            self.remove(tag);
            return;
        }
        if !tags.is_empty() {
            let _stopped = self.sender.send(Message::RemoveMany(tags));
        }
    }

    /// Arms or updates the `due` timer on an already-parked tagged waiter.
    pub(crate) fn arm_timer(&self, tag: u64, due: Instant) {
        if tag != 0 {
            let _stopped = self.sender.send(Message::ArmTimer(tag, due));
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

    /// Wakes the next waiter for one Flow of `arrival`, which the claim it
    /// woke left (see [`Self::left`]). A claim that parks later saw that
    /// Flow itself.
    pub(crate) fn pass_on(&self, arrival: &Arrival) {
        if !self.epochs.has_parked(&arrival.flow_type) {
            return;
        }
        let one = Arrival {
            count: 1,
            ..arrival.clone()
        };
        // Only a stopped node has no waiter thread.
        let _stopped = self.sender.send(Message::Arrived(vec![one]));
    }

    /// Whether a claim `woken` for an arrival leaves it to others when it ends
    /// with the Flows `taken` ([`Woken::left_by`]).
    pub(crate) fn left<'a>(
        &self,
        woken: &Woken,
        taken: impl IntoIterator<Item = (&'a [u8], &'a [u8], u8)>,
    ) -> bool {
        woken.left_by(taken, || self.mixed(woken))
    }

    /// Whether claims that may take different Flows wait for the type of the
    /// arrival a claim was `woken` for.
    pub(crate) fn mixed(&self, woken: &Woken) -> bool {
        self.epochs.mixed(&woken.arrival.flow_type, Instant::now())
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
        let mut pending_wakes: Vec<PendingWake> = Vec::new();
        loop {
            let now = Instant::now();
            board.fire_into(now, &mut pending_wakes);
            if now.saturating_duration_since(checked) >= CANCEL_CHECK {
                board.cancelled_into(now, &mut pending_wakes);
                checked = now;
            }
            flush_wakes(&mut pending_wakes);
            if now.saturating_duration_since(last_shard_tick) >= SHARD_IDLE_TICK {
                wake_idle_shards(shards);
                last_shard_tick = now;
            }
            let until_cancel = CANCEL_CHECK.saturating_sub(now.saturating_duration_since(checked));
            let until_tick =
                SHARD_IDLE_TICK.saturating_sub(now.saturating_duration_since(last_shard_tick));
            let next = (!board.has_untold()).then(|| board.next_timer());
            let timeout = next
                .unwrap_or(Some(now))
                .map_or(until_cancel, |at| at.saturating_duration_since(now))
                .min(until_cancel)
                .min(until_tick);
            let first = match messages.recv_timeout(timeout) {
                Ok(message) => message,
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => break,
            };
            let batch_now = Instant::now();
            let keep_going =
                handle_batch(&mut board, messages, first, batch_now, &mut pending_wakes);
            flush_wakes(&mut pending_wakes);
            if !keep_going {
                break;
            }
        }
        flush_wakes(&mut pending_wakes);
        board.stop_all();
        while let Ok(message) = messages.try_recv() {
            if let Message::Park(parked) = message {
                (parked.resume)(Wake::Stopped);
            }
        }
    }
}

fn flush_wakes(wakes: &mut Vec<PendingWake>) {
    for (resume, wake) in wakes.drain(..) {
        resume(wake);
    }
    if wakes.capacity() > MAX_IDLE_WAKE_CAP {
        wakes.shrink_to(256);
    }
}

enum PendingArrivals {
    Empty,
    One(Vec<Arrival>),
    Many(ArrivalCoalescer),
}

impl PendingArrivals {
    fn push(&mut self, items: Vec<Arrival>) {
        if items.is_empty() {
            return;
        }
        match std::mem::replace(self, Self::Empty) {
            Self::Empty => *self = Self::One(items),
            Self::One(first) => {
                let mut coalescer = ArrivalCoalescer::default();
                coalescer.extend_vec(first);
                coalescer.extend_vec(items);
                *self = Self::Many(coalescer);
            }
            Self::Many(mut coalescer) => {
                coalescer.extend_vec(items);
                *self = Self::Many(coalescer);
            }
        }
    }

    fn flush(&mut self, board: &mut Board, now: Instant, wakes: &mut Vec<PendingWake>) {
        match std::mem::replace(self, Self::Empty) {
            Self::Empty => {}
            Self::One(items) => board.arrived_into(items, now, wakes),
            Self::Many(coalescer) => {
                board.arrived_into(coalescer.into_vec(), now, wakes);
            }
        }
    }
}

/// Processes `first` and up to `MAX_DRAIN_PER_TICK - 1` immediately queued
/// messages, coalescing consecutive `Message::Arrived` bursts while preserving
/// strict channel FIFO order around parks, removals, timer arms, and stop.
fn handle_batch(
    board: &mut Board,
    messages: &Receiver<Message>,
    first: Message,
    now: Instant,
    wakes: &mut Vec<PendingWake>,
) -> bool {
    let mut pending = PendingArrivals::Empty;
    if !dispatch_message(board, &mut pending, first, now, wakes) {
        return false;
    }
    for _ in 1..MAX_DRAIN_PER_TICK {
        match messages.try_recv() {
            Ok(message) => {
                if !dispatch_message(board, &mut pending, message, now, wakes) {
                    return false;
                }
            }
            Err(TryRecvError::Empty) => break,
            Err(TryRecvError::Disconnected) => {
                pending.flush(board, now, wakes);
                return false;
            }
        }
    }
    pending.flush(board, now, wakes);
    true
}

fn dispatch_message(
    board: &mut Board,
    pending: &mut PendingArrivals,
    message: Message,
    now: Instant,
    wakes: &mut Vec<PendingWake>,
) -> bool {
    match message {
        Message::Arrived(arrivals) => {
            pending.push(arrivals);
            true
        }
        Message::Park(parked) => {
            pending.flush(board, now, wakes);
            board.park_into(parked, now, wakes);
            true
        }
        Message::Remove(tag) => {
            pending.flush(board, now, wakes);
            board.remove_by_tag(tag, now);
            true
        }
        Message::RemoveMany(tags) => {
            pending.flush(board, now, wakes);
            for tag in tags {
                board.remove_by_tag(tag, now);
            }
            true
        }
        Message::ArmTimer(tag, due) => {
            pending.flush(board, now, wakes);
            board.arm_timer(tag, due);
            true
        }
        Message::Stop => {
            pending.flush(board, now, wakes);
            false
        }
    }
}
