//! Lightweight per-batch `OpenRaft` responder and synchronous per-lane FIFO
//! completion tracker (ADR-018).
//!
//! Replaces per-round `ProgressResponder` (`2 × tokio::oneshot`) and per-lane
//! Tokio tasks with one shared `Arc<BatchCommit>` per `write_many` batch,
//! firing directly from `on_commit` (making `sm::Worker`'s later `on_complete`
//! a one-instruction no-op).

use std::any::Any;
use std::collections::{HashMap, VecDeque};
use std::marker::PhantomData;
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

    /// Attaches `(lane, seq)` to slot `index`, returning `Some(outcome)` if the
    /// slot had already resolved before attachment.
    fn attach(&self, index: usize, lane: u16, seq: u64) -> Option<Result<(), String>> {
        let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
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
    fn resolve_entry(&mut self, entry: LaneEntry) -> (Committed, Result<(), String>) {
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

    fn drain_ready(&mut self, out: &mut Vec<(Committed, Result<(), String>)>) {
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

/// Preserves strict per-lane FIFO completion and fail-stop propagation across
/// both proposed and read-only rounds without spawning per-lane Tokio tasks.
#[derive(Default)]
pub(super) struct LaneTracker {
    lanes: Mutex<HashMap<u16, LaneQueue>>,
}

impl LaneTracker {
    /// Attaches an entire batch of `(lane, done, slot_index)` rounds under a
    /// single mutex acquisition (`slot_index = None` for read-only rounds,
    /// `Some(idx)` for proposed rounds in `batch`), then invokes every ready
    /// callback outside the lock.
    pub(super) fn attach_batch(
        &self,
        rounds: impl IntoIterator<Item = (u16, Committed, Option<usize>)>,
        batch: Option<&BatchCommit>,
        lost_reason: Option<&str>,
    ) {
        let mut ready = Vec::new();
        {
            let mut lanes = self.lanes.lock().unwrap_or_else(PoisonError::into_inner);
            for (lane, done, slot_index) in rounds {
                let queue = lanes.entry(lane).or_default();
                let seq = queue.next_seq;
                queue.next_seq = seq.saturating_add(1);
                let outcome = match (slot_index, batch, lost_reason) {
                    (None, _, _) => Some(Ok(())),
                    (Some(_), _, Some(reason)) => Some(Err(reason.to_owned())),
                    (Some(idx), Some(batch), None) => batch.attach(idx, lane, seq),
                    (Some(_), None, None) => Some(Err("the round was not offered".to_owned())),
                };
                queue.pending.push_back(LaneEntry { seq, done, outcome });
                queue.drain_ready(&mut ready);
            }
        }
        invoke_all(ready);
    }

    fn complete(&self, lane: u16, seq: u64, outcome: Result<(), String>) {
        let mut ready = Vec::new();
        {
            let mut lanes = self.lanes.lock().unwrap_or_else(PoisonError::into_inner);
            let Some(queue) = lanes.get_mut(&lane) else {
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
        }
        invoke_all(ready);
    }
}

fn invoke_all(ready: Vec<(Committed, Result<(), String>)>) {
    for (done, outcome) in ready {
        done(outcome);
    }
}
