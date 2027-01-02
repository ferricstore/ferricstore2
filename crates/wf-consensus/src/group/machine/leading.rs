//! How a member comes to lead (ADR-018): once it applied the first entry of
//! its term, its machine is promoted, if the member still leads then. And when
//! one that is to hand leadership on may (ADR-020).

use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use openraft::RaftMetrics;
use openraft::type_config::alias::LogIdOf;
use openraft::type_config::async_runtime::watch::WatchReceiver;
use wf_ports::consensus::log::{Applied, CommittedProposal, ReplicatedMachine};

use super::super::Config;
use super::super::roles::{self, Role};
use super::{Bridge, failed, machine_call};

/// A member's machine and the term it was promoted in, 0 while it follows. Both
/// change together, one change after the other: what is heard of a term may be
/// heard late, when the member leads again, and a machine told then to follow
/// would be a leader's.
#[derive(Clone)]
pub(in super::super) struct Leading {
    machine: Arc<dyn ReplicatedMachine>,
    term: Arc<AtomicU64>,
    /// Held while one change is made.
    changing: Arc<Mutex<()>>,
}

impl Leading {
    /// `machine`, which follows.
    pub(in super::super) fn of(machine: Arc<dyn ReplicatedMachine>) -> Self {
        Self {
            machine,
            term: Arc::default(),
            changing: Arc::default(),
        }
    }

    fn changing(&self) -> MutexGuard<'_, ()> {
        // It guards no value that a panic elsewhere could leave half changed.
        self.changing.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The term, which the proposer reads.
    pub(in super::super) fn term(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.term)
    }

    /// The machine leads in `term`; `done` once it serves.
    pub(super) fn begin(&self, term: u64, done: Applied) {
        let _one = self.changing();
        self.term.store(term, Ordering::Release);
        self.machine.promote(done);
    }

    /// The machine follows if `over`, which may clear the term, says so of the
    /// one it was promoted in.
    pub(in super::super) fn end_if(&self, over: impl FnOnce(&AtomicU64) -> bool) {
        let _one = self.changing();
        if over(&self.term) {
            self.machine.demote();
        }
    }
}

/// Whether member `id` leads in `term`, in which it was elected, as `metrics`
/// say; `None` while they are from before that.
fn says(metrics: &RaftMetrics<Config>, (term, id): (u64, u64)) -> Option<bool> {
    let now = metrics.current_term;
    if metrics.running_state.is_ok() && now == term && metrics.current_leader == Some(id) {
        return Some(true);
    }
    let voted = &metrics.vote.leader_id;
    let over = metrics.running_state.is_err()
        || now > term
        || (now == term && metrics.current_leader.is_some())
        || (voted.term, voted.node_id) > (term, id);
    over.then_some(false)
}

impl Bridge {
    /// Whether this member leads in `term` now, voting or not.
    fn led_in(&self, term: u64) -> bool {
        self.metrics
            .get()
            .is_some_and(|metrics| says(&metrics.borrow_watched(), (term, self.id)) == Some(true))
    }

    /// Whether this member leads as a voter in `term` now.
    fn leads_in(&self, term: u64) -> bool {
        self.led_in(term)
            && self.metrics.get().is_some_and(|metrics| {
                roles::held(&metrics.borrow_watched(), self.id) == Some(Role::Voter)
            })
    }

    /// Whether this member, which applies the first entry of its `term`, leads
    /// as a voter in it, once its metrics say whether it does.
    ///
    /// `OpenRaft` publishes them once a round of its core, and within one round
    /// the core can win the election, hear that the entry is committed and have
    /// it applied. A lone voter can be as fast before the bridge is given its
    /// metrics at all. Taking what they said before that for an answer left a
    /// leader that took no request until the next election. The core knows
    /// whether the member leads before it has the entry applied, and does not
    /// wait for that before its next round, so the metrics say it soon.
    pub(super) async fn comes_to_lead(&self, term: u64) -> bool {
        let mut metrics = self.metrics.wait().await.clone();
        loop {
            let said = says(&metrics.borrow_watched(), (term, self.id));
            if let Some(leads) = said {
                return leads && self.leads_in(term);
            }
            if metrics.changed().await.is_err() {
                return false;
            }
        }
    }

    /// Promotes the machine for `term`, every earlier entry applied. Refuses
    /// promotion if uncommitted local rounds remain from an earlier term so
    /// the leader cannot diverge silently. A promotion that ends after another
    /// member took over is undone: the watcher may have demoted the machine
    /// before it ended, and cleared its term, so it will not demote it again.
    /// A member that leads on without voting keeps the term: it still
    /// proposes the rounds its shards decided.
    pub(super) async fn promote(
        &self,
        term: u64,
        pending: &mut Vec<CommittedProposal>,
        last_log_id: &mut Option<LogIdOf<Config>>,
    ) -> io::Result<()> {
        self.flush_and_commit(pending, last_log_id).await?;
        if self.handed.total() != self.own_applied.load(Ordering::Acquire) {
            return Err(failed(
                &"uncommitted local rounds remain from an earlier term",
            ));
        }
        let clear = |led: &AtomicU64| {
            let _cleared = led.compare_exchange(term, 0, Ordering::AcqRel, Ordering::Acquire);
        };
        if let Err(error) = machine_call(|done| self.leading.begin(term, done)).await {
            self.leading.end_if(|led| {
                clear(led);
                false
            });
            return Err(error);
        }
        self.leading.end_if(|led| {
            if led.load(Ordering::Acquire) == term && self.leads_in(term) {
                return false;
            }
            if !self.led_in(term) {
                clear(led);
            }
            true
        });
        Ok(())
    }

    /// Demotes the machine of a member that is to hand on its leadership of
    /// `term`, and says whether it may now (ADR-020): the machine decides
    /// nothing more, and each round it decided is committed and applied. One
    /// still on its way, however late, would be lost to the member that leads
    /// next, which stops this node. Once a round was lost the node is stopped
    /// already, and the group does not wait for it. A machine that leads in a
    /// later term by now leads on.
    pub(in super::super) fn rests(&self, term: u64) -> bool {
        let mut leads_on = false;
        self.leading.end_if(|led| {
            leads_on = led.load(Ordering::Acquire) > term;
            !leads_on
        });
        // Asked first: no round is handed on once it is quiet.
        !leads_on
            && self.machine.quiet()
            && (self.handed.lost()
                || self.handed.total() == self.own_applied.load(Ordering::Acquire))
    }
}
