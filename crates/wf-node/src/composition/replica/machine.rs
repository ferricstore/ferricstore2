//! The node as its group's machine (ADR-018): committed rounds replayed into
//! the shards, promotion and demotion, and snapshots of the shards'
//! portable images.

mod transfer;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};

use wf_application::commands::queue::ServiceError;

use wf_ports::consensus::log::{
    Applied, Captured, CommittedProposal, ConsensusLogError, ReplicatedMachine, SnapshotSource,
};
use wf_storage::log::EntryLog;

use crate::supervision::shard::command::{self, Logged};
use crate::supervision::shard::role::Role;
use crate::supervision::shard::{ReplayItem, Request};

use super::super::replay::route_into;
use super::super::router::{Router, WakeMask};
use transfer::{export, install};

fn machine_error(problem: &str) -> ConsensusLogError {
    ConsensusLogError::new(problem.to_owned())
}

/// What a countdown waits on: the answers left, the first failure and the
/// call to make.
struct Waiting {
    left: AtomicUsize,
    failure: Mutex<Option<ConsensusLogError>>,
    done: Mutex<Option<Applied>>,
}

/// Joins the shards' answers to one machine call.
#[derive(Clone)]
struct Countdown(Arc<Waiting>);

impl Countdown {
    /// Waits for `parts` answers; with none, `done` is called at once.
    fn new(parts: usize, done: Applied) -> Option<Self> {
        if parts == 0 {
            done(Ok(()));
            return None;
        }
        Some(Self(Arc::new(Waiting {
            left: AtomicUsize::new(parts),
            failure: Mutex::new(None),
            done: Mutex::new(Some(done)),
        })))
    }

    fn part(&self, outcome: Result<(), ServiceError>) {
        let Waiting {
            left,
            failure,
            done,
        } = &*self.0;
        if let Err(error) = outcome {
            *failure.lock().unwrap_or_else(PoisonError::into_inner) =
                Some(machine_error(&error.to_string()));
        }
        if left.fetch_sub(1, Ordering::AcqRel) != 1 {
            return;
        }
        let finished = done.lock().unwrap_or_else(PoisonError::into_inner).take();
        let failure = failure
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(done) = finished {
            done(failure.map_or(Ok(()), Err));
        }
    }
}

/// Leads once every shard serves, then reports; the log's window grows
/// first, so the leader's own rounds are kept in memory from its first.
fn promoted(role: Role, window: Arc<LogWindow>, done: Applied) -> Applied {
    Box::new(move |outcome| {
        if outcome.is_ok() {
            window.promote(&role);
        }
        done(outcome);
    })
}

/// The window of entry bytes a member's entry log keeps in memory, by its
/// role (ADR-024): a leader serves lagging members from its log, so it keeps
/// the log's own; a follower reads entries again only to apply them after a
/// stall, and keeps a smaller one.
pub(super) struct LogWindow {
    log: Arc<EntryLog>,
    /// The window while leading and while following; the leader's is never
    /// the smaller, so a promotion never drops bytes.
    sizes: (usize, usize),
    /// Held while the window changes, so a demotion that is still dropping
    /// bytes never shrinks the log of a member promoted again meanwhile.
    changing: Mutex<()>,
}

impl LogWindow {
    pub(super) fn new(log: Arc<EntryLog>, (leader, follower): (usize, usize)) -> Self {
        Self {
            log,
            sizes: (leader.max(follower), follower),
            changing: Mutex::new(()),
        }
    }

    pub(super) fn memory_bytes(&self) -> usize {
        self.log.memory_bytes()
    }

    /// Grows the window, then lets `role` lead: no round the leader logs is
    /// dropped from memory first.
    fn promote(&self, role: &Role) {
        let _held = self.changing.lock().unwrap_or_else(PoisonError::into_inner);
        self.log.set_window(self.sizes.0);
        role.lead();
    }

    /// Shrinks the window of a member that follows: the log drops, a chunk
    /// of entries at a time, the bytes it kept as a leader.
    fn demoted(&self, role: &Role) {
        let _held = self.changing.lock().unwrap_or_else(PoisonError::into_inner);
        if !role.serves() {
            self.log.set_window(self.sizes.1);
        }
    }
}

/// The node as its group's machine.
pub(super) struct Replicas {
    pub(super) router: Weak<Router>,
    pub(super) role: Role,
    /// The window of the member's entry log.
    pub(super) window: Arc<LogWindow>,
}

impl Replicas {
    /// The node stops (ADR-034): its shards decide no more client requests
    /// and go quiet, as on a demotion, and are not promoted again.
    pub(super) fn stop_serving(&self) {
        self.role.stop();
        quiet(&self.router);
    }
}

/// Tells every shard to go quiet: it stops its timers and leases.
fn quiet(router: &Weak<Router>) {
    if let Some(router) = router.upgrade() {
        for index in 0..router.shards.len() {
            router.send(
                index,
                Request::Quiet {
                    done: Box::new(drop),
                },
            );
        }
    }
}

/// Routes committed proposals to shards in parallel without serial decode.
fn route_proposals(
    router: &Router,
    proposals: Vec<CommittedProposal>,
) -> Option<Vec<Vec<ReplayItem>>> {
    command::peek::route_proposals(
        router.shards.len(),
        proposals,
        &|bytes| router.route_bytes(bytes),
        |record, tmp| route_into(Logged::decode(record)?, router.shard_count, tmp),
    )
}

impl ReplicatedMachine for Replicas {
    fn apply(&self, proposals: Vec<CommittedProposal>, done: Applied) {
        let Some(router) = self.router.upgrade() else {
            return done(Err(machine_error("the node is stopping")));
        };
        let Some(per_shard) = route_proposals(&router, proposals) else {
            return done(Err(machine_error("a committed round does not decode")));
        };
        let parts = per_shard.iter().filter(|items| !items.is_empty()).count();
        let Some(countdown) = Countdown::new(parts, done) else {
            return;
        };
        let mut wakes = WakeMask::default();
        for (index, items) in per_shard.into_iter().enumerate() {
            if items.is_empty() {
                continue;
            }
            let part = countdown.clone();
            let done = Box::new(move |outcome| part.part(outcome));
            router.send_deferred(index, Request::Replay { items, done }, &mut wakes);
        }
        router.flush_wakes(&mut wakes);
    }

    fn promote(&self, done: Applied) {
        let Some(router) = self.router.upgrade() else {
            return done(Err(machine_error("the node is stopping")));
        };
        let weak = Weak::clone(&self.router);
        let role = self.role.clone();
        let window = Arc::clone(&self.window);
        let policies = Box::new(move |policies: Result<Vec<_>, ServiceError>| {
            let (Ok(policies), Some(router)) = (policies, weak.upgrade()) else {
                return done(Err(machine_error("shard 0 did not hand over its policies")));
            };
            let promoted = promoted(role, window, done);
            let Some(countdown) = Countdown::new(router.shards.len(), promoted) else {
                return;
            };
            for index in 0..router.shards.len() {
                let part = countdown.clone();
                let done = Box::new(move |outcome| part.part(outcome));
                let policies = policies.clone();
                router.send(index, Request::Live { policies, done });
            }
        });
        router.send(0, Request::Policies { done: policies });
    }

    fn snapshot(&self, done: Captured) -> bool {
        // A leader's shards hold rounds the log does not have yet.
        if self.role.serves() {
            return false;
        }
        match self.router.upgrade() {
            Some(router) => done(Ok(Box::new(export(&router)))),
            None => done(Err(machine_error("the node is stopping"))),
        }
        true
    }

    fn install(&self, snapshot: Box<dyn SnapshotSource>, done: Applied) {
        let Some(router) = self.router.upgrade() else {
            return done(Err(machine_error("the node is stopping")));
        };
        done(install(&router, snapshot));
    }

    fn demote(&self) {
        // Called on every change while this member does not lead.
        if !self.role.serves() {
            return;
        }
        self.role.follow();
        quiet(&self.router);
        self.window.demoted(&self.role);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::time::Duration;

    use wf_storage::log::{EntryId, EntryLog, GroupLogLimits};
    use wf_test_support::resources::TestResources;

    use super::*;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    const LEADER: usize = 1024 * 1024;
    const FOLLOWER: usize = 1024;
    const ENTRY_BYTES: usize = 512;

    /// A member, its log, and the directory that holds it.
    type Member = (Replicas, Arc<EntryLog>, TestResources);

    /// A member that follows, its log opened under `open` bytes of window.
    fn member(open: usize, windows: (usize, usize)) -> TestResult<Member> {
        let resources = TestResources::new()?;
        let path = resources.path().join("group");
        let log = EntryLog::open_keeping(&path, GroupLogLimits::default(), open)?;
        let log = Arc::new(log);
        let window = Arc::new(LogWindow::new(Arc::clone(&log), windows));
        let replicas = Replicas {
            router: Weak::new(),
            role: Role::follower(),
            window,
        };
        Ok((replicas, log, resources))
    }

    /// Appends entries `from..from + 100`, one at a time, each written
    /// before the next.
    fn append(log: &EntryLog, from: u64) -> TestResult {
        for index in from..from + 100 {
            let id = EntryId {
                term: 1,
                node: 1,
                index,
            };
            let (sender, durable) = mpsc::channel();
            let done = Box::new(move |outcome| {
                let _sent = sender.send(outcome);
            });
            log.append(vec![(id, vec![7; ENTRY_BYTES].into())], done)?;
            durable.recv_timeout(Duration::from_secs(10))??;
        }
        Ok(())
    }

    /// Runs the promotion's last step, as the shards do once they serve;
    /// what it reported.
    fn promote(replicas: &Replicas, outcome: Result<(), ConsensusLogError>) -> bool {
        let (sender, reported) = mpsc::channel();
        let done: Applied = Box::new(move |outcome| {
            let _sent = sender.send(outcome.is_ok());
        });
        promoted(replicas.role.clone(), Arc::clone(&replicas.window), done)(outcome);
        reported.try_recv().is_ok_and(|reported| reported)
    }

    #[test]
    fn a_demoted_member_shrinks_its_log_window_and_a_promoted_one_grows_it() -> TestResult {
        let (replicas, log, _dir) = member(FOLLOWER, (LEADER, FOLLOWER))?;
        append(&log, 1)?;
        assert!(log.memory_bytes() <= FOLLOWER + ENTRY_BYTES, "a follower");
        assert!(promote(&replicas, Ok(())) && replicas.role.serves());
        append(&log, 101)?;
        assert!(
            log.memory_bytes() >= 100 * ENTRY_BYTES,
            "a leader: {}",
            log.memory_bytes()
        );
        replicas.demote();
        assert!(!replicas.role.serves());
        assert!(
            log.memory_bytes() <= FOLLOWER,
            "demoted: {}",
            log.memory_bytes()
        );
        append(&log, 201)?;
        assert!(
            log.memory_bytes() <= FOLLOWER + ENTRY_BYTES,
            "a follower again"
        );
        Ok(())
    }

    #[test]
    fn a_member_that_never_led_or_failed_to_lead_or_stops_keeps_its_window() -> TestResult {
        // Opened under the leader's window, as one that led: demoting a
        // member that does not lead changes nothing.
        let (replicas, log, _dir) = member(LEADER, (LEADER, FOLLOWER))?;
        append(&log, 1)?;
        replicas.demote();
        assert!(log.memory_bytes() >= 100 * ENTRY_BYTES, "demoted at rest");
        // A promotion that failed leaves the window alone, and says so.
        let (replicas, log, _dir) = member(FOLLOWER, (LEADER, FOLLOWER))?;
        assert!(!promote(
            &replicas,
            Err(machine_error("a shard did not serve"))
        ));
        assert!(!replicas.role.serves());
        append(&log, 1)?;
        assert!(log.memory_bytes() <= FOLLOWER + ENTRY_BYTES, "a follower");
        // A member told to stop keeps what it holds.
        assert!(promote(&replicas, Ok(())));
        append(&log, 101)?;
        let held = log.memory_bytes();
        replicas.stop_serving();
        assert_eq!(log.memory_bytes(), held);
        Ok(())
    }

    #[test]
    fn a_follower_window_above_the_leader_s_never_shrinks_a_promoted_log() -> TestResult {
        let window = 100 * ENTRY_BYTES;
        let (replicas, log, _dir) = member(window, (FOLLOWER, window))?;
        append(&log, 1)?;
        let held = log.memory_bytes();
        assert!(held >= window, "{held}");
        assert!(promote(&replicas, Ok(())));
        assert_eq!(log.memory_bytes(), held);
        Ok(())
    }

    /// A demotion that ran long finds the member promoted again: it does
    /// not drop the bytes the new leader keeps.
    #[test]
    fn a_late_demotion_leaves_the_log_of_a_member_that_leads_again() -> TestResult {
        let (replicas, log, _dir) = member(FOLLOWER, (LEADER, FOLLOWER))?;
        assert!(promote(&replicas, Ok(())));
        append(&log, 1)?;
        let held = log.memory_bytes();
        replicas.window.demoted(&replicas.role);
        assert_eq!(log.memory_bytes(), held);
        Ok(())
    }
}
