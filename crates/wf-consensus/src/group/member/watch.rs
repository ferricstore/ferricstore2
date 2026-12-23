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

/// Clears `leader_term` to `0` when it holds a term at or before `up_to_term`
/// (or unconditionally on shutdown / channel close), so a lagging watcher wake
/// from an older term never clobbers a newly promoted higher term.
fn clear_if_stale(leader_term: &AtomicU64, up_to_term: u64, force: bool) {
    let _cleared = leader_term.try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
        (current != 0 && (force || current <= up_to_term)).then_some(0)
    });
}

/// Demotes the machine on every server-state change while this member does not
/// lead, or leads without voting (the machine's demote does nothing while it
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
        // Whatever was seen before: a leadership too brief for this task to
        // see may still have promoted the machine.
        let (serves, seen_term, shutdown) = {
            let seen = metrics.borrow_watched();
            let term = seen.vote.leader_id.term;
            let leadership = (seen.current_leader, term);
            if logged != Some(leadership) {
                logged = Some(leadership);
                log_leadership(id, leadership);
            }
            let is_voter = seen
                .membership_config
                .membership()
                .voter_ids()
                .any(|voter| voter == id);
            let shutdown = seen.state == ServerState::Shutdown;
            let serves = !shutdown && seen.current_leader == Some(id) && is_voter;
            (serves, term, shutdown)
        };
        if !serves {
            clear_if_stale(&leader_term, seen_term, shutdown);
            machine.demote();
        }
        if metrics.changed().await.is_err() {
            if serves {
                clear_if_stale(&leader_term, seen_term, true);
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
    use openraft::type_config::async_runtime::watch::WatchSender;
    use openraft::{Membership, ServerState, StoredMembership};
    use tokio::sync::Notify;
    use wf_ports::consensus::log::{
        Applied, Captured, CommittedProposal, ReplicatedMachine, SnapshotSource,
    };

    use super::{clear_if_stale, watch};
    use crate::group::Config;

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

    fn leader_metrics(id: u64) -> Result<RaftServerMetrics<Config>, Box<dyn std::error::Error>> {
        let voters = BTreeSet::from([id]);
        let membership = Arc::new(StoredMembership::new(
            None,
            Membership::new(vec![voters.clone()], voters)?,
        ));
        Ok(RaftServerMetrics {
            id,
            vote: Vote::new_committed(3, id),
            state: ServerState::Leader,
            current_leader: Some(id),
            last_leader_contact: None,
            membership_config: Arc::clone(&membership),
            committed_membership_config: membership,
        })
    }

    #[test]
    fn fatal_storage_error_or_closed_metrics_demotes_a_leader()
    -> Result<(), Box<dyn std::error::Error>> {
        let runtime = tokio::runtime::Runtime::new()?;
        runtime.block_on(async {
            let machine = Arc::new(CountingDemote::default());
            let leader_term = Arc::new(AtomicU64::new(3));
            let mut metrics = leader_metrics(1)?;
            let (tx, rx) = Config::watch_channel(metrics.clone());
            let task = tokio::spawn(watch(
                rx,
                1,
                Arc::clone(&machine) as _,
                Arc::clone(&leader_term),
            ));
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
    fn dropping_metrics_channel_while_leading_demotes() -> Result<(), Box<dyn std::error::Error>> {
        let runtime = tokio::runtime::Runtime::new()?;
        runtime.block_on(async {
            let machine = Arc::new(CountingDemote::default());
            let leader_term = Arc::new(AtomicU64::new(3));
            let (tx, rx) = Config::watch_channel(leader_metrics(1)?);
            let task = tokio::spawn(watch(
                rx,
                1,
                Arc::clone(&machine) as _,
                Arc::clone(&leader_term),
            ));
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
        clear_if_stale(&term, 4, false);
        assert_eq!(term.load(Ordering::Acquire), 5);
        clear_if_stale(&term, 5, false);
        assert_eq!(term.load(Ordering::Acquire), 0);
        term.store(6, Ordering::Release);
        clear_if_stale(&term, 2, true);
        assert_eq!(term.load(Ordering::Acquire), 0);
    }
}
