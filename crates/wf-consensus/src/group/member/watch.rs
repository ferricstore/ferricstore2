//! A member's watcher (ADR-018): it demotes the machine once the member
//! stops leading, and logs each leader and term the member learns of
//! (ADR-031). And why the member's Raft core stopped by itself, once it did
//! (ADR-046).

use std::sync::atomic::{AtomicU64, Ordering};

use futures_util::FutureExt;
use openraft::errors::Fatal;
use openraft::metrics::RaftServerMetrics;
use openraft::type_config::alias::WatchReceiverOf;
use openraft::type_config::async_runtime::watch::WatchReceiver;
use openraft::{RaftMetrics, ServerState};

use super::super::Config;
use super::super::machine::Leading;
use super::super::transport::Transport;
use super::Member;

impl<T: Transport> Member<T> {
    /// Why this member's Raft core stopped by itself, once it did: `OpenRaft`
    /// stops it on a fatal error, a storage failure or a snapshot it failed
    /// to build (ADR-046), or it panicked, and the member then takes no part
    /// in its group. `None` while it runs.
    #[must_use]
    pub fn failed(&self) -> Option<String> {
        ended(self.raft.metrics()).map(|why| why.to_string())
    }
}

/// Why the core behind `metrics` ended, once it did. A core that stops says
/// why in its last metrics; one that panics leaves them as they were, and
/// only that they end tells.
fn ended(mut metrics: WatchReceiverOf<Config, RaftMetrics<Config>>) -> Option<Fatal<Config>> {
    loop {
        // Asked before the look: what metrics that ended hold is their last.
        let changed = metrics.changed().now_or_never();
        if let Err(why) = &metrics.borrow_watched().running_state {
            return Some(why.clone());
        }
        match changed {
            Some(Ok(())) => {}
            Some(Err(_)) => return Some(Fatal::Panicked),
            None => return None,
        }
    }
}

/// Whether member `id` is a voter in the membership `seen` reports.
fn is_voter(seen: &RaftServerMetrics<Config>, id: u64) -> bool {
    seen.membership_config
        .membership()
        .voter_ids()
        .any(|voter| voter == id)
}

/// What the machine owes a change of what its member knows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Due {
    /// The member leads as a voter: nothing.
    Nothing,
    /// The member leads on in this term without voting (ADR-020): the machine
    /// is demoted unless it leads in a later one, but its term stays, since a
    /// round a shard was deciding when the demotion reached it is still this
    /// leader's to propose, and one refused would stop the node.
    Quiet(u64),
    /// Every term up to this one is over for the member, and the machine is
    /// demoted if it was promoted in one of them.
    Over(u64),
    /// The member's core stopped: the machine is demoted whatever its term.
    Stopped,
}

/// The term in which the member leads without voting. Its vote may be an older
/// one, the last that its disk saved. But it voted when it was elected, and a
/// leader's membership is changed only by entries of its own, so the one that
/// took its vote is from this term.
fn quiet_in(seen: &RaftServerMetrics<Config>) -> u64 {
    let changed = seen.membership_config.log_id().as_ref();
    let changed = changed.map_or(0, |at| at.leader_id.term);
    changed.max(seen.vote.leader_id.term)
}

/// What `seen` proves about member `id`'s machine.
///
/// Under `leader_id_adv`, `(term, id)` outranks `(term, other)` for any
/// `other < id`, and a `Candidate` in `term` can still win `term`. Only a
/// higher `node_id` vote in `term` proves `id` cannot lead in `term`;
/// otherwise only terms strictly below `term` are over.
fn due(seen: &RaftServerMetrics<Config>, id: u64) -> Due {
    if seen.state == ServerState::Shutdown {
        return Due::Stopped;
    }
    if seen.current_leader == Some(id) {
        return if is_voter(seen, id) {
            Due::Nothing
        } else {
            Due::Quiet(quiet_in(seen))
        };
    }
    let vote = &seen.vote.leader_id;
    Due::Over(if vote.node_id > id {
        vote.term
    } else {
        vote.term.saturating_sub(1)
    })
}

/// Clears the term the machine was promoted in once it is over, returning
/// whether the machine should be demoted. A lagging watcher wake from an
/// older term or a pre-election state in the same term never clobbers or
/// demotes a newly promoted leader.
fn demotes(leader_term: &AtomicU64, due: Due) -> bool {
    match due {
        Due::Nothing => false,
        Due::Quiet(term) => leader_term.load(Ordering::Acquire) <= term,
        Due::Over(up_to_term) => leader_term
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                (current != 0 && current <= up_to_term).then_some(0)
            })
            .is_ok(),
        Due::Stopped => {
            leader_term.store(0, Ordering::Release);
            true
        }
    }
}

/// Demotes the machine on every server-state change that proves this member
/// no longer leads as a voter (the machine's demote does nothing while it
/// follows). Subscribes to `server_metrics` rather than full `metrics` so high
/// commit/apply rates on a healthy leader do not wake this task. A leader
/// demoted to a replica stops taking writes at once but leads on until what it
/// proposed is committed, then hands leadership on (`roles::keep`), so none of
/// its rounds is lost. Each change of leader or term is logged (ADR-031).
pub(super) async fn watch(
    mut metrics: WatchReceiverOf<Config, RaftServerMetrics<Config>>,
    id: u64,
    leading: Leading,
) {
    let mut logged = None;
    loop {
        let owed = {
            let seen = metrics.borrow_watched();
            let term = seen.vote.leader_id.term;
            let leadership = (seen.current_leader, term);
            if logged != Some(leadership) {
                logged = Some(leadership);
                log_leadership(id, leadership);
            }
            due(&seen, id)
        };
        leading.end_if(|term| demotes(term, owed));
        if metrics.changed().await.is_err() {
            leading.end_if(|term| demotes(term, Due::Stopped));
            return;
        }
    }
}

/// Logs the leader member `id` knows of in a term (ADR-031).
fn log_leadership(id: u64, (leader, term): (Option<u64>, u64)) {
    if let Some(leader) = leader {
        tracing::info!("member {id}: member {leader} leads in term {term}");
    } else {
        tracing::info!("member {id}: no leader in term {term}");
    }
}

#[cfg(test)]
mod tests;
