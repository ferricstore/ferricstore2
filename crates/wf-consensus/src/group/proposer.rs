//! Ordered proposals (ADR-018): a leader's shard rounds become entries in
//! the order they arrive, and each round's completion runs once its entry is
//! committed (a majority holds it durably), after the earlier rounds of the
//! same lane completed. A round without changes still waits for its lane's
//! earlier rounds, as its answer may read their changes. A round whose
//! entry is refused or lost reports why, and so does every later round on
//! its lane, which may hold the lost changes (a read in a round without
//! changes as much as a write).
//!
//! A leader proposes while a quorum acknowledged it within half its lease.
//! `OpenRaft` refuses a leader's writes once no quorum acknowledged it
//! within its lease, and the leader's shards applied a round before it is
//! proposed, so a refused round stops the node; a follower that pauses
//! (installing a snapshot, its disk stalled) while the other is down made
//! the leader stop. A round now waits for the quorum, up to [`HOLD`].
//!
//! The rounds waiting go to the group as one batch, which the group writes
//! whole, in the term the leader offered it in, or refuses whole; the
//! proposer waits for the group's answer before the next batch so leader WAL
//! writes pipeline cleanly with in-flight follower replication.

mod handed;
mod responder;
#[cfg(test)]
mod tests;

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use openraft::errors::{ClientWriteError, ForwardToLeader};
use openraft::type_config::alias::{CommittedLeaderIdOf, WatchReceiverOf};
use openraft::type_config::async_runtime::watch::WatchReceiver;
use openraft::vote::RaftLeaderId;
use openraft::{Instant, Raft, RaftMetrics};
use tokio::sync::mpsc;

use super::machine::{Bridge, wrap};
use super::{Config, Proposal};

pub(super) use handed::Handed;
pub use responder::GroupResponder;
use responder::{BatchCommit, LaneTracker, SlotOutcome};

/// How recently a quorum must have acknowledged this leader for it to
/// propose: half its lease (`election_timeout_max`, set in `member`), so a
/// proposal reaches the core before the lease lapses.
const FRESH: Duration = Duration::from_millis(500);
/// How long a round waits for a quorum before it is proposed anyway.
const HOLD: Duration = Duration::from_secs(30);
/// The most rounds offered in one batch.
const BATCH: usize = 1_024;
/// How long a leader whose batch was refused for its lease waits before it
/// looks for the quorum again, so it does not spin while its core catches up.
const AGAIN: Duration = Duration::from_millis(5);

/// Whether a member with `metrics` may propose now: a quorum acknowledged
/// it within [`FRESH`], or it needs none (its group's only voter), or it
/// does not lead, so waiting gains nothing (its proposal is refused and its
/// round reported lost, as when leadership moved).
fn heard(metrics: &RaftMetrics<Config>) -> bool {
    metrics.current_leader != Some(metrics.id)
        || metrics.membership_config.membership().voter_ids().count() < 2
        || metrics
            .last_quorum_acked
            .as_ref()
            .is_some_and(|acked| acked.elapsed() < FRESH)
}

/// Waits until this member may propose ([`heard`]) or `until` passed.
async fn quorum_heard(
    metrics: &mut WatchReceiverOf<Config, RaftMetrics<Config>>,
    until: Option<tokio::time::Instant>,
) {
    loop {
        let is_heard = heard(&metrics.borrow_watched());
        if is_heard || until.is_none_or(|until| tokio::time::Instant::now() >= until) {
            return;
        }
        // An acknowledgment republishes the metrics; look again shortly
        // either way.
        if let Ok(Err(_closed)) =
            tokio::time::timeout(Duration::from_millis(20), metrics.changed()).await
        {
            return;
        }
    }
}

/// `error` as `OpenRaft` words it, with why it sends the write elsewhere:
/// this member does not lead, hands leadership on, or lost its lease.
fn why(error: &ClientWriteError<Config>) -> String {
    match error {
        ClientWriteError::ForwardToLeader(forward)
        | ClientWriteError::LogEntryDiscarded(forward) => {
            format!("{error} ({:?})", forward.reason)
        }
        _ => error.to_string(),
    }
}

/// Called once the round's entry committed, or with why it did not.
pub type Committed = Box<dyn FnOnce(Result<(), String>) + Send>;

struct Round {
    lane: u16,
    term: Option<u64>,
    proposal: Option<Proposal>,
    done: Committed,
}

/// Hands rounds to the group in order; clones share the queue.
#[derive(Clone)]
pub struct Proposer {
    epoch: u64,
    rounds: mpsc::UnboundedSender<Round>,
    handed: Arc<Handed>,
    /// The term in which this member's state machine is currently promoted as
    /// leader (`0` while following or demoted).
    leader_term: Arc<AtomicU64>,
}

impl Proposer {
    /// Proposes `body` (none for a round without changes) on `lane`.
    pub fn propose(&self, lane: u16, body: Option<Vec<u8>>, done: Committed) {
        let proposal = body.map(|bytes| wrap(self.epoch, &bytes));
        self.propose_prepared(lane, proposal, done);
    }

    /// The 9-byte `[NORMAL, epoch_be]` entry header so callers can encode a
    /// round directly into one buffer and wrap via [`Proposal::from_prefixed_vec`].
    #[must_use]
    pub const fn entry_prefix(&self) -> [u8; 9] {
        let [e0, e1, e2, e3, e4, e5, e6, e7] = self.epoch.to_be_bytes();
        [super::codec::NORMAL, e0, e1, e2, e3, e4, e5, e6, e7]
    }

    /// Wraps `parts` with this proposer's epoch into a shared [`Proposal`]
    /// directly on the caller's thread for [`Self::propose_prepared`].
    #[must_use]
    pub fn prepare(&self, parts: &[&[u8]]) -> Proposal {
        let epoch = self.epoch.to_be_bytes();
        let mut all = Vec::with_capacity(parts.len().saturating_add(1));
        all.push(epoch.as_slice());
        all.extend_from_slice(parts);
        Proposal::of(&all)
    }

    /// Proposes an already-prepared [`Proposal`] (none for a round without
    /// changes) on `lane`.
    pub fn propose_prepared(&self, lane: u16, proposal: Option<Proposal>, done: Committed) {
        // Counted before it goes: the round is the machine's already.
        let term = if proposal.is_some() {
            self.handed.add(lane);
            let current = self.leader_term.load(Ordering::Acquire);
            (current != 0).then_some(current)
        } else {
            None
        };
        if let Err(returned) = self.rounds.send(Round {
            lane,
            term,
            proposal,
            done,
        }) {
            if returned.0.proposal.is_some() {
                self.handed.lose();
            }
            (returned.0.done)(Err("the group's proposer stopped".to_owned()));
        }
    }

    /// Whether the bridge has promoted this member into a leader term.
    #[cfg(test)]
    pub(super) fn is_leading(&self) -> bool {
        self.leader_term.load(Ordering::Acquire) != 0
    }
}

/// The proposer and the loop to run on the group's runtime.
pub(super) fn start(
    raft: Raft<Config, Bridge>,
    id: u64,
    epoch: u64,
    handed: Arc<Handed>,
    leader_term: Arc<AtomicU64>,
) -> (Proposer, impl Future<Output = ()> + Send + 'static) {
    let (rounds, queue) = mpsc::unbounded_channel();
    let lanes = Arc::new(LaneTracker::of(Arc::clone(&handed)));
    (
        Proposer {
            epoch,
            rounds,
            handed,
            leader_term,
        },
        run(raft, id, queue, lanes),
    )
}

/// Whether the member with `metrics` leads in `term`. The vote they hold is
/// the last one its disk saved, which a leader just elected is ahead of: its
/// first round was taken for lost then, and a lost round stops the node.
fn leads(metrics: &RaftMetrics<Config>, term: u64) -> bool {
    metrics.current_leader == Some(metrics.id) && metrics.current_term == term
}

/// Refusal wording matching `OpenRaft`'s `NotLeader` forward error.
fn not_leader_reason(metrics: &WatchReceiverOf<Config, RaftMetrics<Config>>) -> String {
    let forward = metrics
        .borrow_watched()
        .current_leader
        .map_or_else(ForwardToLeader::<Config>::empty, |leader| {
            ForwardToLeader::new(leader, ())
        });
    let error = ClientWriteError::ForwardToLeader(forward);
    format!("the round's entry was not committed: {}", why(&error))
}

enum OfferOutcome {
    Submitted(Arc<BatchCommit>),
    Lost(String),
}

/// Offers `proposals` to the group as one batch, pinned strictly to `(id, term)`,
/// and waits for the group's answer; a batch refused for the lease alone is
/// offered again once a quorum heard the leader, until `until`.
async fn offer(
    ctx: &mut Context,
    term: u64,
    proposals: &[Proposal],
    until: Option<tokio::time::Instant>,
) -> OfferOutcome {
    let expected = CommittedLeaderIdOf::<Config>::new(term, ctx.id);
    loop {
        if !leads(&ctx.metrics.borrow_watched(), term) {
            return OfferOutcome::Lost(not_leader_reason(&ctx.metrics));
        }
        quorum_heard(&mut ctx.metrics, until).await;
        if !leads(&ctx.metrics.borrow_watched(), term) {
            return OfferOutcome::Lost(not_leader_reason(&ctx.metrics));
        }
        let batch = BatchCommit::new(proposals.len(), Arc::clone(&ctx.lanes));
        let writes = proposals.iter().enumerate().map(|(index, proposal)| {
            (
                proposal.clone(),
                Some(GroupResponder::new(Arc::clone(&batch), index)),
            )
        });
        if let Err(error) = ctx.raft.write_many(writes).with_leader(expected).await {
            return OfferOutcome::Lost(format!("the group refused the round: {error}"));
        }
        // The group answers in order: once it answered this, it answered
        // the batch, and a refusal reached its writes.
        if let Err(error) = ctx.raft.with_raft_state(|_| ()).await {
            return OfferOutcome::Lost(format!("the group refused the round: {error}"));
        }
        match batch.first_outcome() {
            Some(SlotOutcome::LeaseExpired)
                if until.is_none_or(|until| tokio::time::Instant::now() < until) =>
            {
                tokio::time::sleep(AGAIN).await;
            }
            Some(SlotOutcome::Forward(reason)) => return OfferOutcome::Lost(reason),
            _ => return OfferOutcome::Submitted(batch),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BatchKind {
    ReadOnly,
    Unpromoted,
    Term(u64),
}

type SlotBuf = Vec<(u16, Committed, Option<usize>)>;

struct Context {
    raft: Raft<Config, Bridge>,
    id: u64,
    metrics: WatchReceiverOf<Config, RaftMetrics<Config>>,
    lanes: Arc<LaneTracker>,
}

async fn flush_batch(
    ctx: &mut Context,
    kind: BatchKind,
    proposals: &mut Vec<Proposal>,
    slots: &mut SlotBuf,
) {
    if slots.is_empty() {
        proposals.clear();
        return;
    }
    match kind {
        BatchKind::ReadOnly => ctx.lanes.attach_batch(slots.drain(..), None, None),
        BatchKind::Unpromoted => {
            let reason = not_leader_reason(&ctx.metrics);
            ctx.lanes.attach_batch(slots.drain(..), None, Some(&reason));
        }
        BatchKind::Term(term) => {
            let until = tokio::time::Instant::now().checked_add(HOLD);
            match offer(ctx, term, proposals, until).await {
                OfferOutcome::Submitted(batch) => {
                    ctx.lanes.attach_batch(slots.drain(..), Some(&batch), None);
                }
                OfferOutcome::Lost(reason) => {
                    ctx.lanes.attach_batch(slots.drain(..), None, Some(&reason));
                }
            }
        }
    }
    proposals.clear();
}

async fn process_burst(
    ctx: &mut Context,
    rounds: &mut Vec<Round>,
    proposals: &mut Vec<Proposal>,
    slots: &mut SlotBuf,
) {
    let mut kind = BatchKind::ReadOnly;
    for round in rounds.drain(..) {
        let next = round
            .proposal
            .as_ref()
            .map(|_| round.term.map_or(BatchKind::Unpromoted, BatchKind::Term));
        if let Some(next_kind) = next
            && kind != BatchKind::ReadOnly
            && kind != next_kind
        {
            flush_batch(ctx, kind, proposals, slots).await;
        }
        if let Some(next_kind) = next {
            kind = next_kind;
        }
        let slot = round.proposal.map(|proposal| {
            let index = proposals.len();
            proposals.push(proposal);
            index
        });
        slots.push((round.lane, round.done, slot));
    }
    flush_batch(ctx, kind, proposals, slots).await;
}

async fn run(
    raft: Raft<Config, Bridge>,
    id: u64,
    mut queue: mpsc::UnboundedReceiver<Round>,
    lanes: Arc<LaneTracker>,
) {
    let mut ctx = Context {
        metrics: raft.metrics(),
        raft,
        id,
        lanes,
    };
    let mut rounds = Vec::with_capacity(64);
    let mut proposals = Vec::with_capacity(64);
    let mut slots: SlotBuf = Vec::with_capacity(64);
    while let Some(round) = queue.recv().await {
        rounds.push(round);
        while rounds.len() < BATCH
            && let Ok(round) = queue.try_recv()
        {
            rounds.push(round);
        }
        process_burst(&mut ctx, &mut rounds, &mut proposals, &mut slots).await;
    }
}
