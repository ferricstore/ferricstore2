//! Lightweight per-batch `OpenRaft` responder and synchronous per-lane FIFO
//! completion tracker (ADR-018).
//!
//! Replaces per-round `ProgressResponder` (`2 × tokio::oneshot`) and per-lane
//! Tokio tasks with one shared `Arc<BatchCommit>` per `write_many` batch,
//! firing directly from `on_commit` (making `sm::Worker`'s later `on_complete`
//! a one-instruction no-op).

use std::any::Any;
use std::collections::VecDeque;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use openraft::OptionalSend;
use openraft::errors::{ClientWriteError, ForwardReason};
use openraft::raft::ClientWriteResult;
use openraft::raft::responder::Responder;
use openraft::type_config::alias::LogIdOf;

use super::super::Config;
use super::{Committed, why};

/// Classification of a single proposal's resolution inside [`BatchCommit`].
#[derive(Clone, Debug)]
pub(super) enum SlotOutcome {
    Committed,
    LeaseExpired,
    Forward(String),
    Failed(String),
}

impl SlotOutcome {
    pub(super) fn into_result(self) -> Result<(), String> {
        match self {
            Self::Committed => Ok(()),
            Self::LeaseExpired => Err("the round's entry was not committed: lease expired".into()),
            Self::Forward(reason) | Self::Failed(reason) => Err(reason),
        }
    }
}

enum Slot {
    Pending,
    Resolved(SlotOutcome),
    Attached { lane: u16, seq: u64 },
}

/// Shared commit-tracking state for one `write_many` batch.
pub(super) struct BatchCommit {
    lanes: Arc<LaneTracker>,
    slots: Mutex<Vec<Slot>>,
}

impl BatchCommit {
    pub(super) fn new(count: usize, lanes: Arc<LaneTracker>) -> Arc<Self> {
        let mut slots = Vec::with_capacity(count);
        slots.resize_with(count, || Slot::Pending);
        Arc::new(Self {
            lanes,
            slots: Mutex::new(slots),
        })
    }

    /// Snapshot of slot 0's outcome if it already resolved before `attach`.
    pub(super) fn first_outcome(&self) -> Option<SlotOutcome> {
        let slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        match slots.first() {
            Some(Slot::Resolved(outcome)) => Some(outcome.clone()),
            _ => None,
        }
    }

    fn resolve(&self, index: usize, outcome: SlotOutcome) {
        let attached = {
            let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
            let Some(slot) = slots.get_mut(index) else {
                return;
            };
            match slot {
                Slot::Pending => {
                    *slot = Slot::Resolved(outcome.clone());
                    None
                }
                Slot::Attached { lane, seq } => {
                    let target = (*lane, *seq);
                    *slot = Slot::Resolved(outcome.clone());
                    Some(target)
                }
                Slot::Resolved(_) => return,
            }
        };
        if let Some((lane, seq)) = attached {
            self.lanes.complete(lane, seq, outcome.into_result());
        }
    }
}

/// Attaches `(lane, seq)` to `slots[index]`, returning `Some(outcome)` if the
/// slot had already resolved before attachment.
fn attach_slot(
    slots: &mut [Slot],
    index: usize,
    lane: u16,
    seq: u64,
) -> Option<Result<(), String>> {
    let slot = slots.get_mut(index)?;
    match slot {
        Slot::Pending => {
            *slot = Slot::Attached { lane, seq };
            None
        }
        Slot::Resolved(outcome) => Some(outcome.clone().into_result()),
        Slot::Attached { .. } => None,
    }
}

/// Lightweight `OpenRaft` [`Responder`] backed by [`BatchCommit`]: zero
/// per-proposal `tokio::oneshot` allocations and a no-op `on_complete` once
/// `on_commit` has already fired.
pub struct GroupResponder<T> {
    batch: Option<Arc<BatchCommit>>,
    index: usize,
    _marker: PhantomData<T>,
}

impl<T> GroupResponder<T> {
    pub(super) const fn new(batch: Arc<BatchCommit>, index: usize) -> Self {
        Self {
            batch: Some(batch),
            index,
            _marker: PhantomData,
        }
    }
}

fn classify_complete<T: Any>(result: &T) -> SlotOutcome {
    let Some(write_result) = (result as &dyn Any).downcast_ref::<ClientWriteResult<Config>>()
    else {
        return SlotOutcome::Committed;
    };
    match write_result {
        Ok(_) => SlotOutcome::Committed,
        Err(ClientWriteError::ForwardToLeader(forward))
            if forward.reason == ForwardReason::LeaseExpired =>
        {
            SlotOutcome::LeaseExpired
        }
        Err(error @ ClientWriteError::ForwardToLeader(_)) => SlotOutcome::Forward(format!(
            "the round's entry was not committed: {}",
            why(error)
        )),
        Err(error) => SlotOutcome::Failed(format!(
            "the round's entry was not committed: {}",
            why(error)
        )),
    }
}

impl<T> Responder<Config, T> for GroupResponder<T>
where
    T: OptionalSend + 'static,
{
    fn on_commit(&mut self, _log_id: LogIdOf<Config>) {
        if let Some(batch) = self.batch.take() {
            batch.resolve(self.index, SlotOutcome::Committed);
        }
    }

    fn on_complete(mut self, result: T) {
        if let Some(batch) = self.batch.take() {
            batch.resolve(self.index, classify_complete(&result));
        }
    }
}

impl<T> Drop for GroupResponder<T> {
    fn drop(&mut self) {
        if let Some(batch) = self.batch.take() {
            batch.resolve(
                self.index,
                SlotOutcome::Failed("the round's entry was not committed".to_owned()),
            );
        }
    }
}

type Ready = (Committed, Result<(), String>);

/// Stack fast-path for ready callbacks: avoids heap allocation in the common
/// single-entry completion case before spilling to a `Vec`.
enum ReadyBatch {
    Empty,
    One(Ready),
    Many(Vec<Ready>),
}

impl ReadyBatch {
    fn push(&mut self, item: Ready) {
        match std::mem::replace(self, Self::Empty) {
            Self::Empty => *self = Self::One(item),
            Self::One(first) => *self = Self::Many(vec![first, item]),
            Self::Many(mut items) => {
                items.push(item);
                *self = Self::Many(items);
            }
        }
    }

    fn invoke(self) {
        match self {
            Self::Empty => {}
            Self::One((done, outcome)) => done(outcome),
            Self::Many(items) => {
                for (done, outcome) in items {
                    done(outcome);
                }
            }
        }
    }
}

struct LaneEntry {
    seq: u64,
    done: Committed,
    outcome: Option<Result<(), String>>,
}

#[derive(Default)]
struct LaneQueue {
    next_seq: u64,
    lost: Option<String>,
    pending: VecDeque<LaneEntry>,
}

impl LaneQueue {
    fn resolve_entry(&mut self, entry: LaneEntry) -> Ready {
        if let Some(reason) = &self.lost {
            let err = Err(format!("an earlier round on its lane was lost: {reason}"));
            return (entry.done, err);
        }
        let outcome = entry.outcome.unwrap_or(Ok(()));
        if let Err(reason) = &outcome {
            self.lost = Some(reason.clone());
        }
        (entry.done, outcome)
    }

    fn drain_ready(&mut self, out: &mut ReadyBatch) {
        while let Some(front) = self.pending.front() {
            if self.lost.is_none() && front.outcome.is_none() {
                break;
            }
            let Some(entry) = self.pending.pop_front() else {
                break;
            };
            out.push(self.resolve_entry(entry));
        }
    }
}

fn lane_mut(lanes: &mut Vec<LaneQueue>, lane: u16) -> Option<&mut LaneQueue> {
    let index = usize::from(lane);
    if index >= lanes.len() {
        lanes.resize_with(index.saturating_add(1), LaneQueue::default);
    }
    lanes.get_mut(index)
}

/// Preserves strict per-lane FIFO completion and fail-stop propagation across
/// both proposed and read-only rounds without spawning per-lane Tokio tasks.
#[derive(Default)]
pub(super) struct LaneTracker {
    lanes: Mutex<Vec<LaneQueue>>,
}

impl LaneTracker {
    /// Attaches an entire batch of `(lane, done, slot_index)` rounds under a
    /// single lock acquisition for `lanes` and one for `batch.slots`
    /// (`slot_index = None` for read-only rounds, `Some(idx)` for proposed
    /// rounds in `batch`), then invokes every ready callback outside the locks.
    pub(super) fn attach_batch(
        &self,
        rounds: impl IntoIterator<Item = (u16, Committed, Option<usize>)>,
        batch: Option<&BatchCommit>,
        lost_reason: Option<&str>,
    ) {
        let mut ready = ReadyBatch::Empty;
        let mut lanes = self.lanes.lock().unwrap_or_else(PoisonError::into_inner);
        let mut batch_slots = batch
            .filter(|_| lost_reason.is_none())
            .map(|batch| batch.slots.lock().unwrap_or_else(PoisonError::into_inner));
        for (lane, done, slot_index) in rounds {
            let Some(queue) = lane_mut(&mut lanes, lane) else {
                continue;
            };
            let seq = queue.next_seq;
            queue.next_seq = seq.saturating_add(1);
            let outcome = match (slot_index, batch_slots.as_deref_mut(), lost_reason) {
                (None, _, _) => Some(Ok(())),
                (Some(_), _, Some(reason)) => Some(Err(reason.to_owned())),
                (Some(idx), Some(slots), None) => attach_slot(slots, idx, lane, seq),
                (Some(_), None, None) => Some(Err("the round was not offered".to_owned())),
            };
            queue.pending.push_back(LaneEntry { seq, done, outcome });
            queue.drain_ready(&mut ready);
        }
        drop(batch_slots);
        drop(lanes);
        ready.invoke();
    }

    fn complete(&self, lane: u16, seq: u64, outcome: Result<(), String>) {
        let mut ready = ReadyBatch::Empty;
        let mut lanes = self.lanes.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(queue) = lanes.get_mut(usize::from(lane)) else {
            return;
        };
        if let Some(front_seq) = queue.pending.front().map(|entry| entry.seq)
            && let Some(offset) = seq
                .checked_sub(front_seq)
                .and_then(|d| usize::try_from(d).ok())
            && let Some(entry) = queue.pending.get_mut(offset)
            && entry.seq == seq
        {
            entry.outcome = Some(outcome);
        } else if let Some(entry) = queue.pending.iter_mut().find(|entry| entry.seq == seq) {
            entry.outcome = Some(outcome);
        }
        queue.drain_ready(&mut ready);
        drop(lanes);
        ready.invoke();
    }
}

/// How many lanes count their rounds apart; a lane past them shares a count.
const COUNTED_LANES: usize = 64;

/// One lane's count on its own cache line.
#[derive(Default)]
#[repr(align(128))]
struct Lane(AtomicU64);

/// The rounds with changes this start's proposer was handed (ADR-041).
pub(in super::super) struct Handed {
    lanes: [Lane; COUNTED_LANES],
}

impl Default for Handed {
    fn default() -> Self {
        Self {
            lanes: std::array::from_fn(|_| Lane::default()),
        }
    }
}

impl Handed {
    /// Counts a round with changes handed on on `lane`.
    pub(in super::super) fn add(&self, lane: u16) {
        if let Some(counted) = usize::from(lane)
            .checked_rem(COUNTED_LANES)
            .and_then(|index| self.lanes.get(index))
        {
            counted.0.fetch_add(1, Ordering::Release);
        }
    }

    /// The rounds counted on every lane.
    pub(in super::super) fn total(&self) -> u64 {
        self.lanes.iter().fold(0, |total, counted| {
            total.wrapping_add(counted.0.load(Ordering::Acquire))
        })
    }
}
