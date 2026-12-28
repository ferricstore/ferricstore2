//! Admission (ADR-017): each shard counts the items waiting in its request
//! queue. A client request is refused as busy, before any part of it is
//! sent, when a shard it needs holds as many as the request's class allows.
//! Requests that start Flows are refused first, so the work that finishes
//! Flows keeps draining the backlog. The node's own requests (snapshots,
//! policy copies, schedules, sweeps) are never refused.
//!
//! A node short of memory or disk (ADR-054) refuses the requests that start
//! Flows whatever the backlog, but for a running Flow's children: without
//! them it would never end, and what it holds would never come free. One whose
//! memory is almost all used refuses what only adds to Flows as well (ADR-056),
//! but not what a Flow may need before it can end: a signal that moves it, a
//! worker's effect, a question to a person.

#[cfg(test)]
mod tests;

use std::sync::atomic::Ordering;

use wf_application::commands::flow::FlowCommand;
use wf_application::commands::queue::ServiceError;

use super::router::Router;

/// Per-shard backlog limits, in items: a batch counts each of its items.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Admission {
    /// Backlog at which requests that start Flows are refused; 0 refuses
    /// every one.
    pub new_work: usize,
    /// Backlog at which other client requests are refused.
    pub other: usize,
}

impl Default for Admission {
    fn default() -> Self {
        Self {
            new_work: 16_384,
            other: 65_536,
        }
    }
}

/// Which limit a request is held to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Class {
    /// Starts Flows.
    New,
    /// Starts Flows a running Flow waits for.
    Children,
    /// Leaves something with a Flow, or for one, and moves none on.
    Adds,
    /// Any other client request.
    Other,
}

impl Class {
    pub(crate) const fn of(command: &FlowCommand) -> Self {
        match command {
            FlowCommand::Create(_)
            | FlowCommand::CreateMany(_)
            | FlowCommand::StartAndClaim(_)
            | FlowCommand::RunSteps(_) => Self::New,
            FlowCommand::SpawnChildren(_) => Self::Children,
            FlowCommand::Fork(command) if command.starts_flows() => Self::New,
            FlowCommand::ValuePut(_) => Self::Adds,
            FlowCommand::Signal(signal) if signal.transition_to.is_none() => Self::Adds,
            _ => Self::Other,
        }
    }
}

impl Router {
    /// Refuses the request when one of `shards` is at its class's limit.
    ///
    /// # Errors
    /// [`ServiceError::Busy`].
    pub(crate) fn admit(
        &self,
        shards: impl IntoIterator<Item = usize>,
        class: Class,
    ) -> Result<(), ServiceError> {
        let limit = self.most_waiting(class);
        let full = shards.into_iter().any(|index| {
            self.shards
                .get(index)
                .is_some_and(|shard| shard.summary.backlog.load(Ordering::Relaxed) >= limit)
        });
        self.busy_when(full, class)
    }

    /// The backlog at which requests of `class` are refused: none on a node
    /// that is short, for those that start Flows of their own, and none on one
    /// whose memory is full for those that only add.
    fn most_waiting(&self, class: Class) -> usize {
        match class {
            Class::New if self.pressure.any() => 0,
            Class::Adds if self.pressure.full() => 0,
            Class::New | Class::Children => self.admission.new_work,
            Class::Adds | Class::Other => self.admission.other,
        }
    }

    /// Refuses as busy when `full`, and counts it (ADR-051).
    fn busy_when(&self, full: bool, class: Class) -> Result<(), ServiceError> {
        if !full {
            return Ok(());
        }
        let [new, other] = &self.busy;
        let refused = match class {
            Class::New | Class::Children => new,
            Class::Adds | Class::Other => other,
        };
        refused.fetch_add(1, Ordering::Relaxed);
        Err(ServiceError::Busy)
    }

    /// Requests refused as busy: those that start Flows, then others.
    pub(super) fn refused(&self) -> [u64; 2] {
        self.busy
            .each_ref()
            .map(|refused| refused.load(Ordering::Relaxed))
    }

    /// Refuses a single-shard request when the shard's backlog plus `pending`
    /// already queued in the caller's batch has reached its class's limit.
    ///
    /// # Errors
    /// [`ServiceError::Busy`].
    pub(crate) fn admit_shard_with_pending(
        &self,
        index: usize,
        pending: usize,
        class: Class,
    ) -> Result<(), ServiceError> {
        let limit = self.most_waiting(class);
        let full = self.shards.get(index).is_some_and(|shard| {
            shard
                .summary
                .backlog
                .load(Ordering::Relaxed)
                .saturating_add(pending)
                >= limit
        });
        self.busy_when(full, class)
    }
}

/// The shards a per-shard grouping sends to.
pub(crate) fn occupied<T>(per_shard: &[Vec<T>]) -> impl Iterator<Item = usize> + '_ {
    per_shard
        .iter()
        .enumerate()
        .filter(|(_, items)| !items.is_empty())
        .map(|(index, _)| index)
}
