//! The node's own requests on limits (ADR-014 step 15): on the shard a limit
//! routes to, spends, leases and releases of its credits; on the shards of the
//! Flows, giving back the places of those whose workers are lost; and on both,
//! before any of them serves, which credits are in use and which are held.

use std::collections::HashSet;
use std::sync::Arc;

use wf_application::commands::flow::effect::Credit;
use wf_application::commands::flow::governance::limit;

use super::super::super::completer::Finish;
use super::super::Done;
use super::super::command::RoundLog;
use super::super::state::lost::GivenBack;
use super::super::state::{Parts, ShardState};

/// Internal fast-path running-limit request bypassing `Term::Map` view
/// allocation and supporting multi-shard batched releases.
pub(crate) enum LimitOp {
    Spend {
        command: Box<limit::Command>,
        done: Done<limit::SpendFast>,
    },
    Lease {
        command: Box<limit::Command>,
        done: Done<(u64, u64)>,
    },
    ReleaseBatch {
        scope: Vec<u8>,
        batches: Vec<(u64, Vec<Vec<u8>>)>,
        done: Done<u64>,
    },
    /// Gives back the places of Flows whose leases ended by `now`.
    GiveBackLost { now: u64, done: Done<GivenBack> },
    /// The extension of this Flow, for which the place of `credit` may have been
    /// taken again, was refused. Nobody waits for it.
    NotExtended { flow: Parts, credit: Credit },
    /// The credits in use of the running limits here; answered at once.
    InUse { done: Done<Vec<Credit>> },
    /// The reservations in these limits that running Flows here hold; answered
    /// at once.
    Held {
        scopes: Arc<HashSet<Vec<u8>>>,
        done: Done<Vec<Vec<u8>>>,
    },
}

impl LimitOp {
    /// Whether a member asks it of its shards before they serve.
    pub(crate) const fn internal(&self) -> bool {
        matches!(self, Self::InUse { .. } | Self::Held { .. })
    }

    pub(in super::super) fn fail(self, error: wf_application::commands::queue::ServiceError) {
        match self {
            Self::Spend { done, .. } => done(Err(error)),
            Self::Lease { done, .. } => done(Err(error)),
            Self::ReleaseBatch { done, .. } => done(Err(error)),
            Self::GiveBackLost { done, .. } => done(Err(error)),
            // The next leader looks for the places that no Flow has.
            Self::NotExtended { .. } => {}
            Self::InUse { done } => done(Err(error)),
            Self::Held { done, .. } => done(Err(error)),
        }
    }
}

/// Decides one request; its answer waits until what it rests on is durable,
/// or `None` when it was answered already.
pub(super) fn handle(
    state: &mut ShardState,
    now: u64,
    op: LimitOp,
    log: &mut RoundLog,
) -> Option<Finish> {
    Some(match op {
        LimitOp::Spend { command, done } => {
            let result = state.limit_spend_fast_into(now, &command, log);
            Finish::boxed(move |durable| done(durable.and(result)))
        }
        LimitOp::Lease { command, done } => {
            let result = state.limit_lease_fast_into(now, &command, log);
            Finish::boxed(move |durable| done(durable.and(result)))
        }
        LimitOp::ReleaseBatch {
            scope,
            batches,
            done,
        } => {
            let result = state.limit_release_batch_into(&scope, &batches, log);
            Finish::boxed(move |durable| done(durable.and(result)))
        }
        LimitOp::GiveBackLost { now, done } => {
            let given_back = state.give_back_lost(now);
            Finish::boxed(move |durable| done(durable.map(|()| given_back)))
        }
        LimitOp::NotExtended { flow, credit } => {
            state.not_extended(&flow, credit);
            return None;
        }
        LimitOp::InUse { done } => {
            done(Ok(state.running_credits_in_use()));
            return None;
        }
        LimitOp::Held { scopes, done } => {
            done(Ok(state.running_credits_held(&scopes)));
            return None;
        }
    })
}
