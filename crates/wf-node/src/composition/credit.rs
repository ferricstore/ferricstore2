//! Governed claims and limit-credit releases (ADR-014 step 15), as
//! `ClaimDueAPI` and `Governance.LimitCache` run them.
//!
//! A governed claim first spends one credit per Flow it may take from the
//! limit's lease (on the shard the limit's scope routes to), then claims
//! with those credits, each claimed Flow stamped with one, and releases the
//! credits no Flow took. Internal spend, lease, and multi-shard release
//! operations bypass `Term::Map` view construction and hit the shard's cached
//! in-memory `limit::Owner` directly.

use std::sync::{Arc, Weak};

use wf_application::commands::flow::governance::limit::{self, Configuration, Fields, Op};
use wf_application::commands::queue::{
    ClaimFlows, ClaimedFlow, PackedClaimedFlows, Partition, Reply, ServiceError,
};

use crate::supervision::shard::state::credit::CreditPool;
use crate::supervision::shard::{Done, LimitOp, Request};
use crate::supervision::waiters::Woken;

use super::claim;
use super::router::Router;

mod admit;
mod cache;
#[cfg(test)]
mod cache_tests;
mod claim_run;
mod empty;
mod fetch;
#[cfg(test)]
mod followup_tests;
#[cfg(test)]
mod handover_tests;
mod lost;
#[cfg(test)]
mod lost_tests;
#[cfg(test)]
mod older_leases_tests;
mod park;
mod release;
mod renew;
#[cfg(test)]
mod renew_tests;
pub(crate) mod running;
#[cfg(test)]
mod scale_tests;
#[cfg(test)]
mod tests;
pub(crate) mod unheld;
#[cfg(test)]
mod wait_tests;
mod waiters;
#[cfg(test)]
mod woken_tests;

use admit::ClaimReply;
pub(in crate::composition) use admit::governed_claim_packed_with;
pub(crate) use cache::Cache;
use release::release;
pub(crate) use release::{release_all, releaser};
pub(crate) use renew::renew_first;

pub(super) const MAX_CHUNK: u64 = 1_000;

/// Typed `FLOW.LIMIT.SPEND` reply produced directly on the limit-owner shard.
pub(super) type SpendReply = limit::SpendFast;

/// How a claim is governed.
pub(crate) struct Governed {
    /// The limit's scope.
    pub(crate) scope: Vec<u8>,
    /// The lease's shard id.
    pub(crate) shard_id: u64,
    /// Spent directly rather than through the cache.
    pub(crate) strict: bool,
    /// Leased first when the spend fails (a policy's running limit).
    pub(crate) auto: Option<AutoLease>,
}

/// A policy running limit's lease: its size, limit and configuration.
pub(crate) struct AutoLease {
    pub(crate) lease_size: u64,
    pub(crate) limit: u64,
    pub(crate) config_version: Option<u64>,
}

pub(super) fn wall_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|elapsed| u64::try_from(elapsed.as_millis()).ok())
        .unwrap_or(0)
}

pub(super) fn send_spend(
    router: &Router,
    scope: &[u8],
    command: limit::Command,
    done: Done<SpendReply>,
) {
    let partition = Partition::parse(scope);
    router.send(
        router.route(&partition),
        Request::Limit(LimitOp::Spend {
            command: Box::new(command),
            done,
        }),
    );
}

pub(super) fn send_lease(
    router: &Router,
    scope: &[u8],
    command: limit::Command,
    done: Done<(u64, u64)>,
) {
    let partition = Partition::parse(scope);
    router.send(
        router.route(&partition),
        Request::Limit(LimitOp::Lease {
            command: Box::new(command),
            done,
        }),
    );
}

pub(super) fn configuration(governed: &Governed) -> Configuration {
    governed
        .auto
        .as_ref()
        .map_or_else(Configuration::default, |auto| Configuration {
            limit: Some(auto.limit),
            config_version: auto.config_version,
            policy_version: None,
        })
}

pub(super) fn lease_command(
    governed: &Governed,
    amount: u64,
    (now_ms, ttl): (Option<u64>, u64),
) -> limit::Command {
    let fields = Fields {
        amount: amount.clamp(1, MAX_CHUNK),
        ttl_ms: Some(ttl),
        now_ms,
        configuration: configuration(governed),
        ..Fields::default()
    };
    limit::Command::internal(
        Op::Lease,
        governed.scope.clone(),
        governed.shard_id,
        fields,
        Configuration::default(),
    )
}

pub(super) fn spend_command(
    governed: &Governed,
    amount: u64,
    (now_ms, ttl): (Option<u64>, u64),
) -> limit::Command {
    let fields = Fields {
        amount,
        ttl_ms: Some(ttl),
        now_ms,
        ..Fields::default()
    };
    limit::Command::internal(
        Op::Spend,
        governed.scope.clone(),
        governed.shard_id,
        fields,
        configuration(governed),
    )
}

fn finish_governed_claim<T>(
    claimed: Result<T, ServiceError>,
    (is_empty, left): (bool, Option<Woken>),
    (release_pool, weak_router, scope, shard_id): (Arc<CreditPool>, Weak<Router>, Vec<u8>, u64),
    parked_orig: Option<(park::EmptyPark, ClaimFlows, Option<Governed>)>,
    repack: impl FnOnce(Reply<T>) -> ClaimReply,
    reply_box: Reply<T>,
) {
    let unused = release_pool.left();
    if !unused.is_empty()
        && let Some(router) = weak_router.upgrade()
    {
        release(&router, (&scope, shard_id), &unused, None);
    }
    if let Some((ctx, orig_request, explicit)) = parked_orig
        && is_empty
    {
        let reply = repack(reply_box);
        let Some(router) = weak_router.upgrade() else {
            return reply.fail(ServiceError::Unavailable);
        };
        let mut task = park::ParkedGoverned::new(
            weak_router,
            ctx.cache,
            orig_request,
            explicit,
            ctx.blocking,
            reply,
        );
        task.woken = left;
        return park::park_after_empty_claim(&router, task, ctx.arrival_epoch);
    }
    // Another claim may need the credits given back to take what is left.
    if let Some(left) = left
        && let Some(router) = weak_router.upgrade()
    {
        router.waiters.pass_on(&left.arrival);
    }
    reply_box(claimed);
}

/// Whether a claim `woken` for an arrival leaves it to others when it ends with
/// the Flows `taken`.
fn left<'a>(
    router: &Weak<Router>,
    woken: &Woken,
    taken: impl Iterator<Item = (&'a [u8], &'a [u8], u8)>,
) -> bool {
    router
        .upgrade()
        .is_some_and(|router| router.waiters.left(woken, taken))
}

/// Runs a governed claim with `ids` (staying packed when `reply` is
/// [`ClaimReply::Packed`] and `request.records.is_none()`), releases any
/// credits no Flow took, and parks blocking empty claims via
/// [`park::park_after_empty_claim`].
fn claim_with_credits(
    router: &Arc<Router>,
    mut request: ClaimFlows,
    governed: Governed,
    ids: Vec<Vec<u8>>,
    mut park_ctx: Option<park::EmptyPark>,
    reply: ClaimReply,
) {
    let scope = governed.scope.clone();
    let shard_id = governed.shard_id;
    let woken = park_ctx.as_mut().and_then(|ctx| ctx.woken.take());
    let parked_orig = park_ctx.map(|ctx| {
        let explicit = request.governance.given.then_some(governed);
        (ctx, request.clone(), explicit)
    });
    request.limit = request.limit.min(ids.len());
    request.block_ms = None;
    let pool = Arc::new(CreditPool::new(scope.clone(), shard_id, ids));
    let ctx = (Arc::clone(&pool), Arc::downgrade(router), scope, shard_id);
    let unpacked_reply: Reply<Vec<ClaimedFlow>> = match reply {
        ClaimReply::Packed(reply) if request.records.is_none() => {
            return claim::start_packed_with_credits(
                router,
                request,
                Some(pool),
                Box::new(move |claimed| {
                    let is_empty = matches!(&claimed, Ok(flows) if flows.is_empty());
                    let left = woken.filter(|woken| {
                        matches!(&claimed, Ok(flows) if left(&ctx.1, woken, claim::packed_named(flows)))
                    });
                    finish_governed_claim(
                        claimed,
                        (is_empty, left),
                        ctx,
                        parked_orig,
                        ClaimReply::Packed,
                        reply,
                    );
                }),
            );
        }
        ClaimReply::Packed(reply) => Box::new(move |result| {
            reply(result.map(|flows| PackedClaimedFlows::from_unpacked(&flows)));
        }),
        ClaimReply::Unpacked(reply) => reply,
    };
    claim::start(
        router,
        request,
        Some(pool),
        Box::new(move |claimed| {
            let is_empty = matches!(&claimed, Ok(flows) if flows.is_empty());
            let left = woken.filter(
                |woken| matches!(&claimed, Ok(flows) if left(&ctx.1, woken, claim::named(flows))),
            );
            finish_governed_claim(
                claimed,
                (is_empty, left),
                ctx,
                parked_orig,
                ClaimReply::Unpacked,
                unpacked_reply,
            );
        }),
    );
}
