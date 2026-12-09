//! The completion thread (ADR-011): waits until each round's changes are
//! durable, then releases its replies. Shard threads never wait for a sync,
//! so they keep applying while the log writer groups their appends.

use std::sync::mpsc::Receiver;
use std::sync::{Arc, Mutex, PoisonError};

use wf_application::commands::flow::Term;
use wf_application::commands::queue::{
    ClaimedFlow, ItemOutcome, PackedClaimedFlows, Reply, ServiceError,
};
use wf_storage::log::GroupLog;

use super::shard::Done;

struct FastOutcomes {
    remaining: usize,
    placed: usize,
    outcomes: Vec<ItemOutcome>,
    failure: Option<ServiceError>,
    reply: Option<Reply<Vec<ItemOutcome>>>,
}

impl FastOutcomes {
    fn record(&mut self, outcomes: Vec<(usize, ItemOutcome)>) {
        self.placed = self.placed.saturating_add(outcomes.len());
        for (position, outcome) in outcomes {
            if outcome.is_err()
                && let Some(slot) = self.outcomes.get_mut(position)
            {
                *slot = outcome;
            }
        }
    }
}

/// Specialized gather for `ItemOutcome` batches: pre-fills `Vec<ItemOutcome>`
/// with `Ok(())` so finishing moves the `Vec` directly without a second
/// allocation or `Option` unwrap copy.
pub(crate) struct OutcomeGather(Mutex<FastOutcomes>);

impl OutcomeGather {
    pub(crate) fn new(items: usize, parts: usize, reply: Reply<Vec<ItemOutcome>>) -> Self {
        Self(Mutex::new(FastOutcomes {
            remaining: parts,
            placed: 0,
            outcomes: vec![Ok(()); items],
            failure: None,
            reply: Some(reply),
        }))
    }

    /// Records one shard's part; the last part sends the reply.
    pub(crate) fn part(&self, result: Result<Vec<(usize, ItemOutcome)>, ServiceError>) {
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
            None if state.placed == state.outcomes.len() => Ok(std::mem::take(&mut state.outcomes)),
            None => Err(ServiceError::Unavailable),
        };
        drop(state);
        reply(result);
    }
}

/// How a fast-path batch (`Create` or `Complete`) delivers its shard part:
/// directly to the caller's reply for single-shard batches, or through a
/// shared `OutcomeGather` without per-shard closure boxing.
pub(crate) enum OutcomeDone {
    Direct(Reply<Vec<ItemOutcome>>),
    Gathered(Arc<OutcomeGather>),
}

impl OutcomeDone {
    pub(crate) fn deliver(self, result: Result<Vec<(usize, ItemOutcome)>, ServiceError>) {
        match self {
            Self::Direct(reply) => {
                reply(result.map(|parts| parts.into_iter().map(|(_, outcome)| outcome).collect()));
            }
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
    Outcomes(OutcomeDone, Vec<(usize, ItemOutcome)>),
    Claim(Done<Vec<ClaimedFlow>>, Vec<ClaimedFlow>),
    ClaimPacked(Done<PackedClaimedFlows>, PackedClaimedFlows),
    Flow(Done<Term>, Result<Term, ServiceError>),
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
            Self::Flow(done, result) => done(durable.and(result)),
            Self::Boxed(done) => done(durable),
        }
    }
}

/// Replies of one shard round and the log sequence covering its changes.
pub(crate) struct Completion {
    pub(crate) sequence: u64,
    pub(crate) finishes: Vec<Finish>,
}

/// The completion thread's loop; returns when every shard has stopped.
pub(crate) fn run(log: &GroupLog, completions: &Receiver<Completion>) {
    let mut durable_up_to: u64 = 0;
    while let Ok(completion) = completions.recv() {
        let durable = if completion.sequence <= durable_up_to {
            Ok(())
        } else {
            let outcome = log
                .wait_durable(completion.sequence)
                .map_err(|_| ServiceError::Unavailable);
            if outcome.is_ok() {
                durable_up_to = completion.sequence;
            }
            outcome
        };
        for finish in completion.finishes {
            finish.call(durable.clone());
        }
    }
}
