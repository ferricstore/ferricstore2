//! Admission (ADR-017): each shard counts the items waiting in its request
//! queue. A client request is refused as busy, before any part of it is
//! sent, when a shard it needs holds as many as the request's class allows.
//! Requests that start Flows are refused first, so the work that finishes
//! Flows keeps draining the backlog. The node's own requests (snapshots,
//! policy copies, schedules, sweeps) are never refused.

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
    /// Any other client request.
    Other,
}

impl Class {
    pub(crate) const fn of(command: &FlowCommand) -> Self {
        match command {
            FlowCommand::Create(_)
            | FlowCommand::CreateMany(_)
            | FlowCommand::StartAndClaim(_)
            | FlowCommand::RunSteps(_)
            | FlowCommand::SpawnChildren(_) => Self::New,
            FlowCommand::Fork(command) if command.starts_flows() => Self::New,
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
        let limit = match class {
            Class::New => self.admission.new_work,
            Class::Other => self.admission.other,
        };
        let full = shards.into_iter().any(|index| {
            self.shards
                .get(index)
                .is_some_and(|shard| shard.summary.backlog.load(Ordering::Relaxed) >= limit)
        });
        self.busy_when(full, class)
    }

    /// Refuses as busy when `full`, and counts it (ADR-051).
    fn busy_when(&self, full: bool, class: Class) -> Result<(), ServiceError> {
        if !full {
            return Ok(());
        }
        let [new, other] = &self.busy;
        let refused = match class {
            Class::New => new,
            Class::Other => other,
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
        let limit = match class {
            Class::New => self.admission.new_work,
            Class::Other => self.admission.other,
        };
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
