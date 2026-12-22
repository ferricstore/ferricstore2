//! A member's watcher (ADR-018): it demotes the machine once the member
//! stops leading, and logs each leader and term the member learns of
//! (ADR-031). And why the member's Raft core stopped by itself, once it did
//! (ADR-046).

use std::sync::Arc;

use futures_util::FutureExt;
use openraft::RaftMetrics;
use openraft::error::Fatal;
use openraft::type_config::alias::WatchReceiverOf;
use openraft::type_config::async_runtime::watch::WatchReceiver;
use wf_ports::consensus::log::ReplicatedMachine;

use super::super::Config;
use super::super::roles::{self, Role};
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

/// Demotes the machine on every change of what this member knows while it
/// does not lead, or leads without voting (the machine's demote does
/// nothing while it follows). A leader demoted to a replica stops taking
/// writes at once but leads on until what it proposed is committed, then
/// hands leadership on (`roles::keep`), so none of its rounds is lost.
/// Each change of leader or term is logged (ADR-031).
pub(super) async fn watch(
    mut metrics: WatchReceiverOf<Config, RaftMetrics<Config>>,
    id: u64,
    machine: Arc<dyn ReplicatedMachine>,
) {
    let mut logged = None;
    loop {
        // Whatever was seen before: a leadership too brief for this task to
        // see may still have promoted the machine.
        let serves = {
            let seen = metrics.borrow_watched();
            let leadership = (seen.current_leader, seen.current_term);
            if logged != Some(leadership) {
                logged = Some(leadership);
                log_leadership(id, leadership);
            }
            seen.running_state.is_ok()
                && seen.current_leader == Some(id)
                && roles::held(&seen, id) == Some(Role::Voter)
        };
        if !serves {
            machine.demote();
        }
        if metrics.changed().await.is_err() {
            if serves {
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
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use openraft::error::Fatal;
    use openraft::type_config::TypeConfigExt;
    use openraft::type_config::async_runtime::watch::WatchSender;
    use openraft::{Membership, RaftMetrics, ServerState, StoredMembership};
    use tokio::sync::Notify;
    use wf_ports::consensus::log::{
        Applied, Captured, CommittedProposal, ReplicatedMachine, SnapshotSource,
    };

    use super::watch;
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

    fn leader_metrics(id: u64) -> Result<RaftMetrics<Config>, Box<dyn std::error::Error>> {
        let mut metrics = RaftMetrics::new_initial(id);
        let voters = BTreeSet::from([id]);
        metrics.current_leader = Some(id);
        metrics.membership_config = Arc::new(StoredMembership::new(
            None,
            Membership::new(vec![voters.clone()], voters)?,
        ));
        Ok(metrics)
    }

    #[test]
    fn fatal_storage_error_or_closed_metrics_demotes_a_leader()
    -> Result<(), Box<dyn std::error::Error>> {
        let runtime = tokio::runtime::Runtime::new()?;
        runtime.block_on(async {
            let machine = Arc::new(CountingDemote::default());
            let mut metrics = leader_metrics(1)?;
            let (tx, rx) = Config::watch_channel(metrics.clone());
            let task = tokio::spawn(watch(rx, 1, Arc::clone(&machine) as _));
            let notified = machine.demoted.notified();
            metrics.state = ServerState::Shutdown;
            metrics.running_state = Err(Fatal::Stopped);
            tx.send(metrics)?;
            tokio::time::timeout(Duration::from_secs(2), notified).await?;
            assert!(
                machine.count.load(Ordering::SeqCst) >= 1,
                "shutdown with current_leader still set must demote"
            );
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
            let (tx, rx) = Config::watch_channel(leader_metrics(1)?);
            let task = tokio::spawn(watch(rx, 1, Arc::clone(&machine) as _));
            drop(tx);
            task.await?;
            assert!(
                machine.count.load(Ordering::SeqCst) >= 1,
                "dropped metrics channel must demote"
            );
            Ok(())
        })
    }
}
