//! The completion thread (ADR-011): waits until each round's changes are
//! durable, then releases its replies. Shard threads never wait for a sync,
//! so they keep applying while the log writer groups their appends.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::thread::JoinHandle;

use wf_application::commands::flow::Term;
use wf_application::commands::flow::query::eval::EncodedQuery;
use wf_application::commands::queue::{
    BatchOutcomes, ClaimedFlow, ItemOutcome, PackedClaimedFlows, Reply, ServiceError,
};
use wf_storage::log::GroupLog;

use super::shard::{CompleteAndClaimDone, Done};

#[cfg(test)]
mod tests;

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

struct SlowOutcomes {
    errors: Vec<(usize, ServiceError)>,
    failure: Option<ServiceError>,
    reply: Option<OutcomeReply>,
}

/// Specialized gather for `ItemOutcome` batches: non-final `AllOk` shard
/// completions never acquire a mutex (lock-free `placed`/`remaining` atomics),
/// allocating zero per-item buffers when every item succeeds and materializing
/// `Vec<ItemOutcome>` only if an item fails or the caller requested
/// `Vec<ItemOutcome>`.
pub(crate) struct OutcomeGather {
    total: usize,
    remaining: AtomicUsize,
    placed: AtomicUsize,
    slow: AtomicBool,
    state: Mutex<SlowOutcomes>,
}

impl OutcomeGather {
    pub(crate) fn new(items: usize, parts: usize, reply: OutcomeReply) -> Self {
        Self {
            total: items,
            remaining: AtomicUsize::new(parts),
            placed: AtomicUsize::new(0),
            slow: AtomicBool::new(false),
            state: Mutex::new(SlowOutcomes {
                errors: Vec::new(),
                failure: None,
                reply: Some(reply),
            }),
        }
    }

    /// Records one shard's part; the last part sends the reply.
    pub(crate) fn part(&self, result: Result<ShardOutcomes, ServiceError>) {
        match result {
            Ok(ShardOutcomes::AllOk(count)) => {
                self.placed.fetch_add(count, Ordering::Relaxed);
            }
            Ok(ShardOutcomes::WithErrors { count, errors }) => {
                self.placed.fetch_add(count, Ordering::Relaxed);
                let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                state.errors.extend(errors);
                self.slow.store(true, Ordering::Relaxed);
            }
            Err(error) => {
                let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                state.failure = Some(error);
                self.slow.store(true, Ordering::Relaxed);
            }
        }
        // `AcqRel` chains every prior part's writes (`placed`, `slow`, and
        // `state` updates released before this decrement) into the final part
        // that observes `prev == 1`.
        if self.remaining.fetch_sub(1, Ordering::AcqRel) != 1 {
            return;
        }
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(reply) = state.reply.take() else {
            return;
        };
        let placed = self.placed.load(Ordering::Relaxed);
        let result = if self.slow.load(Ordering::Relaxed) {
            match state.failure.take() {
                Some(error) => Err(error),
                None if placed != self.total => Err(ServiceError::Unavailable),
                None if state.errors.is_empty() => Ok(BatchOutcomes::AllOk(self.total)),
                None => Ok(materialize_outcomes(
                    self.total,
                    std::mem::take(&mut state.errors),
                )),
            }
        } else if placed == self.total {
            Ok(BatchOutcomes::AllOk(self.total))
        } else {
            Err(ServiceError::Unavailable)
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
    EncodedHistory(Done<Arc<[u8]>>, Result<Arc<[u8]>, ServiceError>),
    EncodedQuery(Done<EncodedQuery>, Result<EncodedQuery, ServiceError>),
    Boxed(Box<dyn FnOnce(Result<(), ServiceError>) + Send>),
}

impl Finish {
    pub(crate) fn boxed(f: impl FnOnce(Result<(), ServiceError>) + Send + 'static) -> Self {
        Self::Boxed(Box::new(f))
    }

    /// Whether it tells a claim that it took nothing.
    pub(crate) fn took_none(&self) -> bool {
        match self {
            Self::Claim(_, claimed) => claimed.is_empty(),
            Self::ClaimPacked(_, claimed) => claimed.is_empty(),
            _ => false,
        }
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
            Self::EncodedHistory(done, result) => done(durable.and(result)),
            Self::EncodedQuery(done, result) => done(durable.and(result)),
            Self::Boxed(done) => done(durable),
        }
    }
}

/// Maximum dedicated completion threads; shards map deterministically by
/// `shard % worker_count`, preserving per-shard FIFO while scaling reply
/// encoding and callback execution across cores.
const MAX_COMPLETERS: usize = 4;

/// Cache-line-padded per-shard durable/committed sequence counter so sibling
/// completer threads never false-share adjacent shards' watermarks.
#[repr(align(64))]
pub(crate) struct ShardSeq(AtomicU64);

impl ShardSeq {
    pub(crate) const fn new(value: u64) -> Self {
        Self(AtomicU64::new(value))
    }

    #[inline]
    pub(crate) fn load(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn store(&self, value: u64) {
        self.0.store(value, Ordering::Release);
    }

    #[inline]
    pub(crate) fn advance(&self, value: u64) {
        if value > self.0.load(Ordering::Relaxed) {
            self.0.store(value, Ordering::Release);
        }
    }
}

/// Number of dedicated completion threads for `shards`.
pub(crate) fn worker_count(shards: u16) -> usize {
    usize::from(shards).clamp(1, MAX_COMPLETERS)
}

/// Replies of one shard round and the log sequence covering its changes.
pub(crate) struct Completion {
    pub(crate) shard: u16,
    pub(crate) sequence: u64,
    pub(crate) finishes: Vec<Finish>,
}

/// Replies of one replicated shard round delivered from the consensus commit
/// callback onto a dedicated completion thread.
pub(crate) struct GroupCompletion {
    pub(crate) shard: u16,
    pub(crate) proposed_seq: u64,
    pub(crate) advance: bool,
    pub(crate) finishes: Vec<Finish>,
    pub(crate) outcome: Result<(), String>,
}

/// Returned handles for a pool of dedicated completion threads.
pub(crate) type StartedCompleters<T> = (Arc<[Sender<T>]>, Arc<[ShardSeq]>, Vec<JoinHandle<()>>);

/// Starts `worker_count(shards)` local-log completion threads.
pub(crate) fn start_local(
    shards: u16,
    log: &Arc<GroupLog>,
) -> Option<StartedCompleters<Completion>> {
    let workers = worker_count(shards);
    let completed_seqs: Arc<[ShardSeq]> =
        (0..usize::from(shards)).map(|_| ShardSeq::new(0)).collect();
    let mut senders = Vec::with_capacity(workers);
    let mut handles = Vec::with_capacity(workers);
    for worker in 0..workers {
        let (sender, receiver) = mpsc::channel();
        let completer_log = Arc::clone(log);
        let tracked_seqs = Arc::clone(&completed_seqs);
        let name = if workers == 1 {
            "wf-completer".to_owned()
        } else {
            format!("wf-completer-{worker}")
        };
        let handle = super::spawn(name, move || {
            run(&completer_log, &receiver, &tracked_seqs);
        })?;
        senders.push(sender);
        handles.push(handle);
    }
    Some((Arc::from(senders), completed_seqs, handles))
}

/// Starts `worker_count(shards)` replicated completion threads so reply
/// encoding, gathers, push pumps, and credit releases never run on `wf-group`.
pub(crate) fn start_group(
    shards: u16,
    poisoned: &Arc<AtomicBool>,
    lost: &Arc<OnceLock<String>>,
) -> Option<StartedCompleters<GroupCompletion>> {
    let workers = worker_count(shards);
    let committed_seqs: Arc<[ShardSeq]> =
        (0..usize::from(shards)).map(|_| ShardSeq::new(0)).collect();
    let mut senders = Vec::with_capacity(workers);
    let mut handles = Vec::with_capacity(workers);
    for worker in 0..workers {
        let (sender, receiver) = mpsc::channel();
        let poisoned = Arc::clone(poisoned);
        let lost = Arc::clone(lost);
        let tracked_seqs = Arc::clone(&committed_seqs);
        let handle = super::spawn(format!("wf-completer-{worker}"), move || {
            run_group(&receiver, &poisoned, &lost, &tracked_seqs);
        })?;
        senders.push(sender);
        handles.push(handle);
    }
    Some((Arc::from(senders), committed_seqs, handles))
}

/// The local completion thread's loop; returns when every shard has stopped.
pub(crate) fn run(log: &GroupLog, completions: &Receiver<Completion>, completed_seqs: &[ShardSeq]) {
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
        {
            slot.advance(completion.sequence);
        }
    }
}

/// The replicated completion thread's loop: runs committed round replies off
/// the consensus runtime and poisons the node on the first lost round
/// (fail-stop, ADR-018).
pub(crate) fn run_group(
    completions: &Receiver<GroupCompletion>,
    poisoned: &AtomicBool,
    lost: &OnceLock<String>,
    committed_seqs: &[ShardSeq],
) {
    while let Ok(completion) = completions.recv() {
        let outcome = match completion.outcome {
            Ok(()) => Ok(()),
            Err(reason) => {
                if lost.set(reason).is_ok() {
                    let reason = lost.get().map_or("", String::as_str);
                    tracing::error!("a replicated round was lost ({reason}); the node stops");
                }
                poisoned.store(true, Ordering::Release);
                Err(ServiceError::Unavailable)
            }
        };
        for finish in completion.finishes {
            finish.call(outcome.clone());
        }
        if completion.advance
            && outcome.is_ok()
            && let Some(slot) = committed_seqs.get(usize::from(completion.shard))
        {
            slot.store(completion.proposed_seq);
        }
    }
}
