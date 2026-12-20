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

mod responder;
#[cfg(test)]
mod tests;

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use openraft::errors::ClientWriteError;
use openraft::type_config::alias::{CommittedLeaderIdOf, WatchReceiverOf};
use openraft::type_config::async_runtime::watch::WatchReceiver;
use openraft::vote::RaftLeaderId;
use openraft::{Instant, Raft, RaftMetrics};
use tokio::sync::mpsc;

use super::machine::{Bridge, wrap};
use super::{Config, Proposal};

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

/// How many lanes count their rounds apart; a lane past them shares a
/// count.
const COUNTED_LANES: usize = 64;

/// One lane's count, on a cache line of its own: the shards that hand
/// rounds on at once each count on their own line.
#[derive(Default)]
#[repr(align(128))]
struct Lane(AtomicU64);

/// The rounds with changes this start's proposer was handed (ADR-041). A
/// leader's shards apply a round as they decide it, then hand it on, so its
/// machine holds every round counted here; until the bridge applied as
/// many of this start's own entries, it holds one past the applied
/// position.
pub(super) struct Handed {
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
    pub(super) fn add(&self, lane: u16) {
        if let Some(counted) = usize::from(lane)
            .checked_rem(COUNTED_LANES)
            .and_then(|index| self.lanes.get(index))
        {
            counted.0.fetch_add(1, Ordering::Release);
        }
    }

    /// The rounds counted on every lane.
    pub(super) fn total(&self) -> u64 {
        self.lanes.iter().fold(0, |total, counted| {
            total.wrapping_add(counted.0.load(Ordering::Acquire))
        })
    }
}

struct Round {
    lane: u16,
    proposal: Option<Proposal>,
    done: Committed,
}

/// Hands rounds to the group in order; clones share the queue.
#[derive(Clone)]
pub struct Proposer {
    epoch: u64,
    rounds: mpsc::UnboundedSender<Round>,
    handed: Arc<Handed>,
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
        if proposal.is_some() {
            self.handed.add(lane);
        }
        if let Err(returned) = self.rounds.send(Round {
            lane,
            proposal,
            done,
        }) {
            (returned.0.done)(Err("the group's proposer stopped".to_owned()));
        }
    }
}

/// The proposer and the loop to run on the group's runtime.
pub(super) fn start(
    raft: Raft<Config, Bridge>,
    epoch: u64,
    handed: Arc<Handed>,
) -> (Proposer, impl Future<Output = ()> + Send + 'static) {
    let (rounds, queue) = mpsc::unbounded_channel();
    (
        Proposer {
            epoch,
            rounds,
            handed,
        },
        run(raft, queue),
    )
}

/// The leader this member is, in the term it leads, if it leads.
fn leading(
    metrics: &WatchReceiverOf<Config, RaftMetrics<Config>>,
) -> Option<CommittedLeaderIdOf<Config>> {
    let metrics = metrics.borrow_watched();
    (metrics.current_leader == Some(metrics.id) && metrics.vote.committed)
        .then(|| metrics.vote.leader_id.to_committed())
}

enum OfferOutcome {
    Submitted(Arc<BatchCommit>),
    Lost(String),
}

/// Offers `proposals` to the group as one batch, in the term this member leads
/// when it first offers them, and waits for the group's answer; a batch
/// refused for the lease alone is offered again once a quorum heard the
/// leader, until `until`.
async fn offer(
    raft: &Raft<Config, Bridge>,
    metrics: &mut WatchReceiverOf<Config, RaftMetrics<Config>>,
    proposals: &[Proposal],
    lanes: &Arc<LaneTracker>,
    until: Option<tokio::time::Instant>,
) -> OfferOutcome {
    let leader = leading(metrics);
    loop {
        quorum_heard(metrics, until).await;
        let batch = BatchCommit::new(proposals.len(), Arc::clone(lanes));
        let writes = proposals.iter().enumerate().map(|(index, proposal)| {
            (
                proposal.clone(),
                Some(GroupResponder::new(Arc::clone(&batch), index)),
            )
        });
        let request = raft.write_many(writes);
        let request = match leader {
            Some(leader) => request.with_leader(leader),
            None => request,
        };
        if let Err(error) = request.await {
            return OfferOutcome::Lost(format!("the group refused the round: {error}"));
        }
        // The group answers in order: once it answered this, it answered
        // the batch, and a refusal reached its writes.
        if let Err(error) = raft.with_raft_state(|_| ()).await {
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

async fn run(raft: Raft<Config, Bridge>, mut queue: mpsc::UnboundedReceiver<Round>) {
    let mut metrics = raft.metrics();
    let lanes = Arc::new(LaneTracker::default());
    let mut rounds = Vec::with_capacity(64);
    let mut proposals = Vec::with_capacity(64);
    while let Some(round) = queue.recv().await {
        rounds.push(round);
        while rounds.len() < BATCH
            && let Ok(round) = queue.try_recv()
        {
            rounds.push(round);
        }
        proposals.clear();
        let mut slots: Vec<(u16, Committed, Option<usize>)> = Vec::with_capacity(rounds.len());
        for round in rounds.drain(..) {
            let slot = if let Some(proposal) = round.proposal {
                let index = proposals.len();
                proposals.push(proposal);
                Some(index)
            } else {
                None
            };
            slots.push((round.lane, round.done, slot));
        }
        if proposals.is_empty() {
            lanes.attach_batch(slots, None, None);
            continue;
        }
        let until = tokio::time::Instant::now().checked_add(HOLD);
        match offer(&raft, &mut metrics, &proposals, &lanes, until).await {
            OfferOutcome::Submitted(batch) => lanes.attach_batch(slots, Some(&batch), None),
            OfferOutcome::Lost(reason) => lanes.attach_batch(slots, None, Some(&reason)),
        }
    }
}
