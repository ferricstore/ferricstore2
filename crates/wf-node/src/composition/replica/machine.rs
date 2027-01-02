//! The node as its group's machine (ADR-018): committed rounds replayed into
//! the shards, promotion and demotion, and snapshots of the shards'
//! portable images.

#[cfg(test)]
mod promote_tests;
mod transfer;

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};

use wf_application::commands::queue::ServiceError;

use wf_ports::consensus::log::{
    Applied, Captured, CommittedProposal, ConsensusLogError, ReplicatedMachine, SnapshotSource,
    Told,
};

use crate::supervision::shard::command::{self, Logged};
use crate::supervision::shard::role::Role;
use crate::supervision::shard::{ReplayItem, Request};

use super::super::access;
use super::super::credit::{release_all, running, unheld};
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

/// Leads once every shard is ready to serve, then reports. The places of running
/// limits that no Flow holds are looked for just before, and freed just after. A
/// member demoted meanwhile does not lead: what its shards decided now would
/// never be committed.
fn promoted(router: Weak<Router>, (role, turns): (Role, Turns), done: Applied) -> Applied {
    Box::new(move |outcome| {
        let (Ok(()), Some(router)) = (&outcome, router.upgrade()) else {
            return done(outcome);
        };
        let free = Arc::clone(&router);
        unheld::find(&router, move |places| {
            if free.workers.lead(|| role.lead()) {
                release_all(&free, places);
            } else {
                quiet(&Arc::downgrade(&free), &turns);
            }
            done(Ok(()));
        });
    })
}

/// How often the shards got ready to decide, and up to which of those times
/// every one of them has heard since that it is over (ADR-020): a shard decides
/// no round after that, and has handed on those it decided.
#[derive(Clone, Default)]
struct Turns(Arc<(AtomicU64, AtomicU64)>);

impl Turns {
    fn begin(&self) {
        self.0.0.fetch_add(1, Ordering::AcqRel);
    }

    /// The latest one.
    fn now(&self) -> u64 {
        self.0.0.load(Ordering::Acquire)
    }

    fn end(&self, turn: u64) {
        self.0.1.fetch_max(turn, Ordering::AcqRel);
    }

    fn ended(&self) -> bool {
        self.0.1.load(Ordering::Acquire) == self.now()
    }
}

/// The node as its group's machine.
pub(super) struct Replicas {
    router: Weak<Router>,
    role: Role,
    turns: Turns,
}

impl Replicas {
    /// The node behind `router`, whose shards decide as `role` says.
    pub(super) fn new(router: Weak<Router>, role: Role) -> Self {
        let turns = Turns::default();
        Self {
            router,
            role,
            turns,
        }
    }

    /// Whether its shards decide client requests.
    pub(super) fn serves(&self) -> bool {
        self.role.serves()
    }

    /// The node stops (ADR-034): its shards decide no more client requests
    /// and go quiet, as on a demotion, and are not promoted again.
    pub(super) fn stop_serving(&self) {
        self.role.stop();
        quiet(&self.router, &self.turns);
    }
}

/// Tells every shard, whose role says that it decides nothing by now, to go
/// quiet: it stops its timers and leases. The turn is over once all heard it.
fn quiet(router: &Weak<Router>, turns: &Turns) {
    let Some(router) = router.upgrade() else {
        return;
    };
    let (turn, turns) = (turns.now(), turns.clone());
    let heard = Box::new(move |heard: Result<(), _>| {
        if heard.is_ok() {
            turns.end(turn);
        }
    });
    let Some(countdown) = Countdown::new(router.shards.len(), heard) else {
        return;
    };
    for index in 0..router.shards.len() {
        let part = countdown.clone();
        let done = Box::new(move |outcome| part.part(outcome));
        router.send(index, Request::Quiet { done });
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
        // One that led until now, and was not told that it stopped, starts
        // over: the search for places that no Flow holds needs shards that
        // decide nothing.
        self.demote();
        self.turns.begin();
        self.role.promote();
        let weak = Weak::clone(&self.router);
        let leading = (self.role.clone(), self.turns.clone());
        let policies = Box::new(move |policies: Result<Vec<_>, ServiceError>| {
            let (Ok(policies), Some(router)) = (policies, weak.upgrade()) else {
                return done(Err(machine_error("shard 0 did not hand over its policies")));
            };
            // The node's own table, which no shard fills as it applies a policy.
            running::hold(&router.running, policies.iter());
            router.running.ahead.forget();
            let promoted = promoted(weak, leading, done);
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
        let led = match self.router.upgrade() {
            Some(router) => router.workers.follow(|| self.role.follow()),
            None => self.role.follow(),
        };
        if led {
            quiet(&self.router, &self.turns);
        }
    }

    fn quiet(&self) -> bool {
        // Without its router the node has no shards any more.
        self.turns.ended() || self.router.strong_count() == 0
    }

    fn asked(&self, question: Vec<u8>, told: Told) {
        match self.router.upgrade() {
            Some(router) => access::answer(&router, &question, told),
            None => told(None),
        }
    }
}
