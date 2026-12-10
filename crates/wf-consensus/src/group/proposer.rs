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
//! proposer waits for the group's answer before the next batch. A core
//! that stalled past the lease takes a batch before the acknowledgments
//! queued behind it and refuses it for the lease; such a batch was not
//! written and nothing after it was, so it is offered again once a quorum
//! heard the leader, up to [`HOLD`].

#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::time::Duration;

use openraft::errors::{ClientWriteError, ForwardReason};
use openraft::impls::ProgressResponder;
use openraft::raft::ClientWriteResult;
use openraft::type_config::alias::{
    CommittedLeaderIdOf, LogIdOf, OneshotReceiverOf, WatchReceiverOf,
};
use openraft::type_config::async_runtime::watch::WatchReceiver;
use openraft::vote::RaftLeaderId;
use openraft::{Instant, Raft, RaftMetrics};
use tokio::sync::mpsc;
use tokio::sync::oneshot::error::TryRecvError;

use super::machine::{Bridge, wrap};
use super::{Config, Proposal};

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
    has_proposal: bool,
    proposal: Option<Proposal>,
    done: Committed,
}

/// Hands rounds to the group in order; clones share the queue.
#[derive(Clone)]
pub struct Proposer {
    epoch: u64,
    rounds: mpsc::UnboundedSender<Round>,
}

impl Proposer {
    /// Proposes `body` (none for a round without changes) on `lane`.
    pub fn propose(&self, lane: u16, body: Option<Vec<u8>>, done: Committed) {
        let proposal = body.map(|bytes| wrap(self.epoch, &bytes));
        self.propose_prepared(lane, proposal, done);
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
        if let Err(returned) = self.rounds.send(Round {
            lane,
            has_proposal: proposal.is_some(),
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
) -> (Proposer, impl Future<Output = ()> + Send + 'static) {
    let (rounds, queue) = mpsc::unbounded_channel();
    (Proposer { epoch, rounds }, run(raft, queue))
}

/// A round's entry once the group answered its batch: the commit point and
/// the write's result to wait for, or the outcome when already known.
enum Taken {
    Waiting(
        OneshotReceiverOf<Config, LogIdOf<Config>>,
        OneshotReceiverOf<Config, ClientWriteResult<Config>>,
    ),
    Known(Result<(), String>),
}

impl Taken {
    async fn outcome(self) -> Result<(), String> {
        match self {
            Self::Known(outcome) => outcome,
            Self::Waiting(committed, applied) => match committed.await {
                Ok(_) => Ok(()),
                // Not committed: the write's own result says why.
                Err(_) => Err(match applied.await {
                    Ok(Err(error)) => {
                        format!("the round's entry was not committed: {}", why(&error))
                    }
                    _ => "the round's entry was not committed".to_owned(),
                }),
            },
        }
    }
}

/// The leader this member is, in the term it leads, if it leads.
fn leading(
    metrics: &WatchReceiverOf<Config, RaftMetrics<Config>>,
) -> Option<CommittedLeaderIdOf<Config>> {
    let metrics = metrics.borrow_watched();
    (metrics.current_leader == Some(metrics.id) && metrics.vote.committed)
        .then(|| metrics.vote.leader_id.to_committed())
}

/// Every one of `count` rounds lost for `reason`.
fn lost(count: usize, reason: &str) -> Vec<Taken> {
    (0..count)
        .map(|_| Taken::Known(Err(reason.to_owned())))
        .collect()
}

/// Offers `proposals` to the group as one batch, in the term this member leads
/// when it first offers them, and waits for the group's answer; a batch
/// refused for the lease alone is offered again once a quorum heard the
/// leader, until `until`. One [`Taken`] a proposal, in order.
async fn offer(
    raft: &Raft<Config, Bridge>,
    metrics: &mut WatchReceiverOf<Config, RaftMetrics<Config>>,
    proposals: &[Proposal],
    until: Option<tokio::time::Instant>,
) -> Vec<Taken> {
    let leader = leading(metrics);
    loop {
        quorum_heard(metrics, until).await;
        let mut writes = Vec::with_capacity(proposals.len());
        let mut taken = Vec::with_capacity(proposals.len());
        for proposal in proposals {
            let (responder, committed, applied) = ProgressResponder::new();
            writes.push((proposal.clone(), Some(responder)));
            taken.push(Taken::Waiting(committed, applied));
        }
        let request = raft.write_many(writes);
        let request = match leader {
            Some(leader) => request.with_leader(leader),
            None => request,
        };
        if let Err(error) = request.await {
            return lost(
                proposals.len(),
                &format!("the group refused the round: {error}"),
            );
        }
        // The group answers in order: once it answered this, it answered
        // the batch, and a refusal reached its writes.
        if let Err(error) = raft.with_raft_state(|_| ()).await {
            return lost(
                proposals.len(),
                &format!("the group refused the round: {error}"),
            );
        }
        let Some(Taken::Waiting(committed, applied)) = taken.first_mut() else {
            return taken;
        };
        let first = match committed.try_recv() {
            Err(TryRecvError::Empty) => return taken,
            Ok(_) => Ok(()),
            // Answered without a commit: the batch was refused whole, or its
            // first entry dropped since.
            Err(TryRecvError::Closed) => match applied.try_recv() {
                Ok(Err(ClientWriteError::ForwardToLeader(forward)))
                    if forward.reason == ForwardReason::LeaseExpired
                        && until.is_none_or(|until| tokio::time::Instant::now() < until) =>
                {
                    tokio::time::sleep(AGAIN).await;
                    continue;
                }
                Ok(Err(error @ ClientWriteError::ForwardToLeader(_))) => {
                    let reason = format!("the round's entry was not committed: {}", why(&error));
                    return lost(proposals.len(), &reason);
                }
                Ok(Ok(_)) => Ok(()),
                Ok(Err(error)) => Err(format!(
                    "the round's entry was not committed: {}",
                    why(&error)
                )),
                Err(_) => Err("the round's entry was not committed".to_owned()),
            },
        };
        if let Some(entry) = taken.first_mut() {
            *entry = Taken::Known(first);
        }
        return taken;
    }
}

/// Runs one lane's completions in strict arrival order without per-round
/// task spawns. Once a round is lost, so is every later round on the lane,
/// one without changes too: each was decided on the lane's state with the
/// lost round's changes, so its answer may hold them.
async fn lane_loop(mut pending: mpsc::UnboundedReceiver<(Committed, Taken)>) {
    let mut lost: Option<String> = None;
    while let Some((done, entry)) = pending.recv().await {
        if let Some(reason) = &lost {
            done(Err(format!(
                "an earlier round on its lane was lost: {reason}"
            )));
            continue;
        }
        let outcome = entry.outcome().await;
        if let Err(reason) = &outcome {
            lost = Some(reason.clone());
        }
        done(outcome);
    }
}

async fn run(raft: Raft<Config, Bridge>, mut queue: mpsc::UnboundedReceiver<Round>) {
    let mut metrics = raft.metrics();
    let mut lanes: HashMap<u16, mpsc::UnboundedSender<(Committed, Taken)>> = HashMap::new();
    let mut rounds = Vec::new();
    let mut proposals = Vec::new();
    while let Some(round) = queue.recv().await {
        rounds.push(round);
        while rounds.len() < BATCH
            && let Ok(round) = queue.try_recv()
        {
            rounds.push(round);
        }
        proposals.clear();
        for round in &mut rounds {
            if let Some(proposal) = round.proposal.take() {
                proposals.push(proposal);
            }
        }
        let mut taken = if proposals.is_empty() {
            Vec::new()
        } else {
            let until = tokio::time::Instant::now().checked_add(HOLD);
            offer(&raft, &mut metrics, &proposals, until).await
        }
        .into_iter();
        for round in rounds.drain(..) {
            let entry = if round.has_proposal {
                taken
                    .next()
                    .unwrap_or_else(|| Taken::Known(Err("the round was not offered".to_owned())))
            } else {
                Taken::Known(Ok(()))
            };
            let lane = lanes.entry(round.lane).or_insert_with(|| {
                let (sender, receiver) = mpsc::unbounded_channel();
                drop(tokio::spawn(lane_loop(receiver)));
                sender
            });
            if let Err(returned) = lane.send((round.done, entry)) {
                (returned.0.0)(Err("the group's proposer stopped".to_owned()));
            }
        }
    }
}
