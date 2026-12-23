//! A member's watcher (ADR-018): it demotes the machine once the member
//! stops leading, and logs each leader and term the member learns of
//! (ADR-031). And why the member's Raft core stopped by itself, once it did
//! (ADR-046).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use futures_util::FutureExt;
use openraft::errors::Fatal;
use openraft::metrics::RaftServerMetrics;
use openraft::type_config::alias::WatchReceiverOf;
use openraft::type_config::async_runtime::watch::WatchReceiver;
use openraft::{RaftMetrics, ServerState};
use wf_ports::consensus::log::ReplicatedMachine;

use super::super::Config;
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

/// Highest leader term proven stale by a non-serving `seen` snapshot for
/// member `id`, paired with whether demotion must be forced unconditionally.
///
/// Under `leader_id_adv`, `(term, id)` outranks `(term, other)` for any
/// `other < id`, and a `Candidate` in `term` can still win `term`. Only a
/// higher `node_id` vote in `term`, losing voting rights while still recorded
/// as `current_leader`, or `ServerState::Shutdown` proves `id` cannot serve
/// as a voting leader in `term`; otherwise only terms strictly below `term`
/// are proven stale.
fn demote_ceiling(seen: &RaftServerMetrics<Config>, id: u64) -> (u64, bool) {
    if seen.state == ServerState::Shutdown {
        return (u64::MAX, true);
    }
    let term = seen.vote.leader_id.term;
    let lost_in_term = (seen.current_leader == Some(id) && !is_voter(seen, id))
        || seen.vote.leader_id.node_id > id;
    let up_to_term = if lost_in_term {
        term
    } else {
        term.saturating_sub(1)
    };
    (up_to_term, false)
}

/// Clears `leader_term` to `0` when it holds a term at or before `up_to_term`
/// (or unconditionally when `force` is set), returning whether the machine
/// should be demoted. A lagging watcher wake from an older term or a
/// pre-election state in the same term never clobbers or demotes a newly
/// promoted leader.
fn clear_if_stale(leader_term: &AtomicU64, up_to_term: u64, force: bool) -> bool {
    leader_term
        .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
            (current != 0 && (force || current <= up_to_term)).then_some(0)
        })
        .is_ok()
        || force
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
    machine: Arc<dyn ReplicatedMachine>,
    leader_term: Arc<AtomicU64>,
) {
    let mut logged = None;
    loop {
        let demote = {
            let seen = metrics.borrow_watched();
            let term = seen.vote.leader_id.term;
            let leadership = (seen.current_leader, term);
            if logged != Some(leadership) {
                logged = Some(leadership);
                log_leadership(id, leadership);
            }
            let serves = seen.state != ServerState::Shutdown
                && seen.current_leader == Some(id)
                && is_voter(&seen, id);
            (!serves).then(|| demote_ceiling(&seen, id))
        };
        if let Some((up_to_term, force)) = demote
            && clear_if_stale(&leader_term, up_to_term, force)
        {
            machine.demote();
        }
        if metrics.changed().await.is_err() {
            if clear_if_stale(&leader_term, u64::MAX, true) {
                machine.demote();
            }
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
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::time::Duration;

    use openraft::impls::Vote;
    use openraft::metrics::RaftServerMetrics;
    use openraft::type_config::TypeConfigExt;
    use openraft::type_config::alias::{VoteOf, WatchSenderOf};
    use openraft::type_config::async_runtime::watch::WatchSender;
    use openraft::{Membership, ServerState, StoredMembership};
    use tokio::sync::Notify;
    use wf_ports::consensus::log::{
        Applied, Captured, CommittedProposal, ReplicatedMachine, SnapshotSource,
    };

    use super::{clear_if_stale, demote_ceiling, watch};
    use crate::group::Config;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    #[derive(Default)]
    struct CountingDemote {
        count: AtomicUsize,
        demoted: Notify,
    }

    impl ReplicatedMachine for CountingDemote {
        fn apply(&self, _proposals: Vec<CommittedProposal>, done: Applied) {
            done(Ok(()));
        }
        fn promote(&self, done: Applied) {
            done(Ok(()));
        }
        fn demote(&self) {
            self.count.fetch_add(1, Ordering::SeqCst);
            self.demoted.notify_waiters();
        }
        fn snapshot(&self, _done: Captured) -> bool {
            false
        }
        fn install(&self, _snapshot: Box<dyn SnapshotSource>, done: Applied) {
            done(Ok(()));
        }
    }

    fn server_metrics(
        id: u64,
        vote: VoteOf<Config>,
        state: ServerState,
        current_leader: Option<u64>,
        voters: &[u64],
    ) -> TestResult<RaftServerMetrics<Config>> {
        let voter_set: BTreeSet<u64> = voters.iter().copied().collect();
        let mut nodes = voter_set.clone();
        nodes.insert(id);
        let membership = Arc::new(StoredMembership::new(
            None,
            Membership::new(vec![voter_set], nodes)?,
        ));
        Ok(RaftServerMetrics {
            id,
            vote,
            state,
            current_leader,
            last_leader_contact: None,
            membership_config: Arc::clone(&membership),
            committed_membership_config: membership,
        })
    }

    fn leader_metrics(id: u64) -> TestResult<RaftServerMetrics<Config>> {
        server_metrics(
            id,
            Vote::new_committed(3, id),
            ServerState::Leader,
            Some(id),
            &[id],
        )
    }

    type WatchHarness = (
        Arc<CountingDemote>,
        Arc<AtomicU64>,
        WatchSenderOf<Config, RaftServerMetrics<Config>>,
        tokio::task::JoinHandle<()>,
    );

    fn spawn_watch(id: u64, term: u64, initial: RaftServerMetrics<Config>) -> WatchHarness {
        let machine = Arc::new(CountingDemote::default());
        let leader_term = Arc::new(AtomicU64::new(term));
        let (tx, rx) = Config::watch_channel(initial);
        let task = tokio::spawn(watch(
            rx,
            id,
            Arc::clone(&machine) as _,
            Arc::clone(&leader_term),
        ));
        (machine, leader_term, tx, task)
    }

    #[test]
    fn fatal_storage_error_or_closed_metrics_demotes_a_leader() -> TestResult {
        let runtime = tokio::runtime::Runtime::new()?;
        runtime.block_on(async {
            let mut metrics = leader_metrics(1)?;
            let (machine, leader_term, tx, task) = spawn_watch(1, 3, metrics.clone());
            let notified = machine.demoted.notified();
            metrics.state = ServerState::Shutdown;
            tx.send(metrics)?;
            tokio::time::timeout(Duration::from_secs(2), notified).await?;
            assert!(
                machine.count.load(Ordering::SeqCst) >= 1,
                "shutdown with current_leader still set must demote"
            );
            assert_eq!(leader_term.load(Ordering::Acquire), 0);
            drop(tx);
            task.await?;
            Ok(())
        })
    }

    #[test]
    fn dropping_metrics_channel_while_leading_demotes() -> TestResult {
        let runtime = tokio::runtime::Runtime::new()?;
        runtime.block_on(async {
            let (machine, leader_term, tx, task) = spawn_watch(1, 3, leader_metrics(1)?);
            drop(tx);
            task.await?;
            assert!(
                machine.count.load(Ordering::SeqCst) >= 1,
                "dropped metrics channel must demote"
            );
            assert_eq!(leader_term.load(Ordering::Acquire), 0);
            Ok(())
        })
    }

    #[test]
    fn clear_if_stale_preserves_newer_term_unless_forced() {
        let term = AtomicU64::new(5);
        assert!(!clear_if_stale(&term, 4, false));
        assert_eq!(term.load(Ordering::Acquire), 5);
        assert!(clear_if_stale(&term, 5, false));
        assert_eq!(term.load(Ordering::Acquire), 0);
        assert!(!clear_if_stale(&term, 5, false));
        term.store(6, Ordering::Release);
        assert!(clear_if_stale(&term, 2, true));
        assert_eq!(term.load(Ordering::Acquire), 0);
        assert!(clear_if_stale(&term, u64::MAX, true));
    }

    async fn settle() {
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
    }

    fn committed2(
        term: u64,
        leader: u64,
        state: ServerState,
        voters: &[u64],
    ) -> TestResult<RaftServerMetrics<Config>> {
        server_metrics(
            2,
            Vote::new_committed(term, leader),
            state,
            Some(leader),
            voters,
        )
    }

    fn check_demote(
        seen: &RaftServerMetrics<Config>,
        initial: u64,
        ceiling: (u64, bool),
        after: u64,
    ) {
        let (up_to_term, force) = demote_ceiling(seen, 2);
        assert_eq!((up_to_term, force), ceiling);
        let term = AtomicU64::new(initial);
        assert_eq!(clear_if_stale(&term, up_to_term, force), after == 0);
        assert_eq!(term.load(Ordering::Acquire), after);
    }

    #[test]
    fn demote_ceiling_same_term_and_shutdown_cases() -> TestResult {
        let all = &[1, 2, 3];
        // Candidate in term 5: ceiling is 4, preserves leader_term = 5.
        let s = server_metrics(2, Vote::new(5, 2), ServerState::Candidate, None, all)?;
        check_demote(&s, 5, (4, false), 5);
        // Follower of lower node_id in term 5: ceiling is 4, preserves leader_term = 5.
        let s = committed2(5, 1, ServerState::Follower, all)?;
        check_demote(&s, 5, (4, false), 5);
        // Older-term wake (term 4) against promoted term 5 does not demote.
        let s = committed2(4, 3, ServerState::Follower, all)?;
        check_demote(&s, 5, (4, false), 5);
        // Higher node_id vote in term 5 clears leader_term 5 -> 0 and demotes.
        let s = server_metrics(2, Vote::new(5, 3), ServerState::Follower, None, all)?;
        check_demote(&s, 5, (5, false), 0);
        // Non-voter leader in term 5 clears leader_term 5 -> 0 and demotes.
        let s = committed2(5, 2, ServerState::Leader, &[1, 3])?;
        check_demote(&s, 5, (5, false), 0);
        // Shutdown always forces demotion regardless of promoted term.
        let s = committed2(3, 2, ServerState::Shutdown, all)?;
        check_demote(&s, 9, (u64::MAX, true), 0);
        Ok(())
    }

    #[test]
    fn watch_preserves_promoted_leader_across_stale_and_same_term_wakes() -> TestResult {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        runtime.block_on(async {
            let all = &[1, 2, 3];
            let initial = server_metrics(2, Vote::new(5, 2), ServerState::Candidate, None, all)?;
            let (machine, leader_term, tx, task) = spawn_watch(2, 5, initial);
            settle().await;
            assert_eq!(leader_term.load(Ordering::Acquire), 5);
            assert_eq!(machine.count.load(Ordering::SeqCst), 0);

            // Follower of lower node_id in same term and older-term wake must not demote.
            tx.send(committed2(5, 1, ServerState::Follower, all)?)?;
            settle().await;
            tx.send(committed2(4, 3, ServerState::Follower, all)?)?;
            settle().await;
            assert_eq!(leader_term.load(Ordering::Acquire), 5);
            assert_eq!(machine.count.load(Ordering::SeqCst), 0);

            // Higher node_id vote in term 5 clears leader_term and demotes once.
            let notified = machine.demoted.notified();
            let higher = server_metrics(2, Vote::new(5, 3), ServerState::Follower, None, all)?;
            tx.send(higher)?;
            tokio::time::timeout(Duration::from_secs(2), notified).await?;
            assert_eq!(leader_term.load(Ordering::Acquire), 0);
            assert_eq!(machine.count.load(Ordering::SeqCst), 1);
            drop(tx);
            task.await?;
            Ok(())
        })
    }
}
