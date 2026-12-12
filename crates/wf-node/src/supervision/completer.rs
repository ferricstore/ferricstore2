//! The completion thread (ADR-011): waits until each round's changes are
//! durable, then releases its replies. Shard threads never wait for a sync,
//! so they keep applying while the log writer groups their appends.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::Receiver;
use std::sync::{Arc, Mutex, PoisonError};

use wf_application::commands::flow::Term;
use wf_application::commands::flow::query::eval::EncodedQuery;
use wf_application::commands::queue::{
    BatchOutcomes, ClaimedFlow, ItemOutcome, PackedClaimedFlows, Reply, ServiceError,
};
use wf_storage::log::GroupLog;

use super::shard::{CompleteAndClaimDone, Done};

/// One shard's per-item outcomes for a fast-path `Create` or `Complete` batch:
/// zero allocations when every item succeeded (the 99.99% hot path).
pub(crate) enum ShardOutcomes {
    /// Every item handled by this shard succeeded (`count` items).
    AllOk(usize),
    /// `count` items handled, with sparse `(request_position, error)` failures.
    WithErrors {
        count: usize,
        errors: Vec<(usize, ServiceError)>,
    },
}

fn materialize_outcomes(total: usize, errors: Vec<(usize, ServiceError)>) -> BatchOutcomes {
    let mut outcomes = vec![Ok(()); total];
    for (position, error) in errors {
        if let Some(slot) = outcomes.get_mut(position) {
            *slot = Err(error);
        }
    }
    BatchOutcomes::Items(outcomes)
}

impl ShardOutcomes {
    pub(crate) fn into_batch_outcomes(self) -> BatchOutcomes {
        match self {
            Self::AllOk(count) => BatchOutcomes::AllOk(count),
            Self::WithErrors { count, errors } => materialize_outcomes(count, errors),
        }
    }
}

/// Callback receiving either compact [`BatchOutcomes`] or materialized
/// `Vec<ItemOutcome>`.
pub(crate) enum OutcomeReply {
    Batch(Reply<BatchOutcomes>),
    Vec(Reply<Vec<ItemOutcome>>),
}

impl OutcomeReply {
    fn send(self, result: Result<BatchOutcomes, ServiceError>) {
        match self {
            Self::Batch(reply) => reply(result),
            Self::Vec(reply) => reply(result.map(BatchOutcomes::into_vec)),
        }
    }
}

struct FastOutcomes {
    total: usize,
    remaining: usize,
    placed: usize,
    errors: Vec<(usize, ServiceError)>,
    failure: Option<ServiceError>,
    reply: Option<OutcomeReply>,
}

impl FastOutcomes {
    fn record(&mut self, outcomes: ShardOutcomes) {
        match outcomes {
            ShardOutcomes::AllOk(count) => {
                self.placed = self.placed.saturating_add(count);
            }
            ShardOutcomes::WithErrors { count, errors } => {
                self.placed = self.placed.saturating_add(count);
                self.errors.extend(errors);
            }
        }
    }
}

/// Specialized gather for `ItemOutcome` batches: allocates zero per-item
/// buffers when every item succeeds, materializing `Vec<ItemOutcome>` only if
/// an item fails or the caller requested `Vec<ItemOutcome>`.
pub(crate) struct OutcomeGather(Mutex<FastOutcomes>);

impl OutcomeGather {
    pub(crate) fn new(items: usize, parts: usize, reply: OutcomeReply) -> Self {
        Self(Mutex::new(FastOutcomes {
            total: items,
            remaining: parts,
            placed: 0,
            errors: Vec::new(),
            failure: None,
            reply: Some(reply),
        }))
    }

    /// Records one shard's part; the last part sends the reply.
    pub(crate) fn part(&self, result: Result<ShardOutcomes, ServiceError>) {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        match result {
            Ok(outcomes) => state.record(outcomes),
            Err(error) => state.failure = Some(error),
        }
        state.remaining = state.remaining.saturating_sub(1);
        if state.remaining > 0 {
            return;
        }
        let Some(reply) = state.reply.take() else {
            return;
        };
        let result = match state.failure.take() {
            Some(error) => Err(error),
            None if state.placed != state.total => Err(ServiceError::Unavailable),
            None if state.errors.is_empty() => Ok(BatchOutcomes::AllOk(state.total)),
            None => Ok(materialize_outcomes(
                state.total,
                std::mem::take(&mut state.errors),
            )),
        };
        drop(state);
        reply.send(result);
    }
}

/// How a fast-path batch (`Create` or `Complete`) delivers its shard part:
/// directly to the caller's reply for single-shard batches, or through a
/// shared `OutcomeGather` without per-shard closure boxing.
pub(crate) enum OutcomeDone {
    Direct(OutcomeReply),
    Gathered(Arc<OutcomeGather>),
}

impl OutcomeDone {
    pub(crate) fn deliver(self, result: Result<ShardOutcomes, ServiceError>) {
        match self {
            Self::Direct(reply) => reply.send(result.map(ShardOutcomes::into_batch_outcomes)),
            Self::Gathered(gather) => gather.part(result),
        }
    }

    pub(crate) fn fail(self, error: ServiceError) {
        self.deliver(Err(error));
    }
}

/// A reply waiting for durability; concrete variants for the hot paths avoid
/// per-request `Box<dyn FnOnce>` heap allocations.
pub(crate) enum Finish {
    Outcomes(OutcomeDone, ShardOutcomes),
    Claim(Done<Vec<ClaimedFlow>>, Vec<ClaimedFlow>),
    ClaimPacked(Done<PackedClaimedFlows>, PackedClaimedFlows),
    CompleteAndClaimPacked(CompleteAndClaimDone, ShardOutcomes, PackedClaimedFlows),
    Flow(Done<Term>, Result<Term, ServiceError>),
    EncodedGet(
        Done<Option<Arc<[u8]>>>,
        Result<Option<Arc<[u8]>>, ServiceError>,
    ),
    EncodedQuery(Done<EncodedQuery>, Result<EncodedQuery, ServiceError>),
    Boxed(Box<dyn FnOnce(Result<(), ServiceError>) + Send>),
}

impl Finish {
    pub(crate) fn boxed(f: impl FnOnce(Result<(), ServiceError>) + Send + 'static) -> Self {
        Self::Boxed(Box::new(f))
    }

    pub(crate) fn call(self, durable: Result<(), ServiceError>) {
        match self {
            Self::Outcomes(done, outcomes) => done.deliver(durable.map(|()| outcomes)),
            Self::Claim(done, claimed) => done(durable.map(|()| claimed)),
            Self::ClaimPacked(done, claimed) => done(durable.map(|()| claimed)),
            Self::CompleteAndClaimPacked(done, outcomes, claimed) => {
                done(durable.map(|()| (outcomes, claimed)));
            }
            Self::Flow(done, result) => done(durable.and(result)),
            Self::EncodedGet(done, result) => done(durable.and(result)),
            Self::EncodedQuery(done, result) => done(durable.and(result)),
            Self::Boxed(done) => done(durable),
        }
    }
}

/// Replies of one shard round and the log sequence covering its changes.
pub(crate) struct Completion {
    pub(crate) shard: u16,
    pub(crate) sequence: u64,
    pub(crate) finishes: Vec<Finish>,
}

/// The completion thread's loop; returns when every shard has stopped.
pub(crate) fn run(
    log: &GroupLog,
    completions: &Receiver<Completion>,
    completed_seqs: &[AtomicU64],
) {
    let mut durable_up_to: u64 = 0;
    while let Ok(completion) = completions.recv() {
        let durable = if completion.sequence <= durable_up_to {
            Ok(())
        } else {
            let outcome = log
                .wait_durable(completion.sequence)
                .map_err(|_| ServiceError::Unavailable);
            if outcome.is_ok() {
                durable_up_to = log.durable_through().max(completion.sequence);
            }
            outcome
        };
        for finish in completion.finishes {
            finish.call(durable.clone());
        }
        // Published after every finish of this round (including credit
        // releases and replies) has executed, so subsequent read-only rounds
        // on the same shard can bypass the completer safely once caught up.
        if durable.is_ok()
            && let Some(slot) = completed_seqs.get(usize::from(completion.shard))
            && completion.sequence > slot.load(Ordering::Relaxed)
        {
            slot.store(completion.sequence, Ordering::Release);
        }
    }
}
