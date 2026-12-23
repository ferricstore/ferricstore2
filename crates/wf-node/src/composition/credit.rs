//! Governed claims and limit-credit releases (ADR-014 step 15), as
//! `ClaimDueAPI` and `Governance.LimitCache` run them.
//!
//! A governed claim first spends one credit per Flow it may take from the
//! limit's lease (on the shard the limit's scope routes to), then claims
//! with those credits, each claimed Flow stamped with one, and releases the
//! credits no Flow took. Internal spend, lease, and multi-shard release
//! operations bypass `Term::Map` view construction and hit the shard's cached
//! in-memory `limit::Owner` directly.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock, Weak};

use wf_application::commands::flow::governance::limit::{self, Configuration, Fields, Op};
use wf_application::commands::queue::{
    ClaimFlows, ClaimedFlow, PackedClaimedFlows, Partition, Reply, ServiceError,
};

use crate::supervision::shard::state::credit::CreditPool;
use crate::supervision::shard::{Done, LimitOp, Releases, Request};
use crate::supervision::waiters::Woken;

use super::claim;
use super::router::{Router, WakeMask};

mod admit;
mod cache;
#[cfg(test)]
mod cache_tests;
mod claim_run;
mod empty;
mod fetch;
#[cfg(test)]
mod followup_tests;
mod park;
mod renew;
pub(crate) mod running;
#[cfg(test)]
mod scale_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod wait_tests;
mod waiters;
#[cfg(test)]
mod woken_tests;

use admit::ClaimReply;
pub(in crate::composition) use admit::governed_claim_packed_with;
pub(crate) use cache::Cache;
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

/// A policy running limit's lease: its size, limit, cluster shard count, and
/// configuration.
pub(crate) struct AutoLease {
    pub(crate) lease_size: u64,
    pub(crate) limit: u64,
    pub(crate) shards: u64,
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

/// Releases credits across one or more `shard_id`s of `scope` in a single
/// shard request (and single WAL record), waking matching credit waiters once
/// durable.
pub(super) fn release_batches(
    router: &Arc<Router>,
    scope: &[u8],
    batches: Vec<(u64, Vec<Vec<u8>>)>,
    wakes: &mut WakeMask,
) {
    if batches.is_empty() {
        return;
    }
    let notify_counts: Vec<(u64, usize)> = batches
        .iter()
        .map(|(shard_id, ids)| (*shard_id, ids.len()))
        .collect();
    let partition = Partition::parse(scope);
    let weak_router = Arc::downgrade(router);
    let notify_scope = scope.to_vec();
    let request = Request::Limit(LimitOp::ReleaseBatch {
        scope: scope.to_vec(),
        batches,
        done: Box::new(move |result| {
            if let Ok(free) = result
                && let Some(router) = weak_router.upgrade()
            {
                let free_usize = usize::try_from(free).unwrap_or(usize::MAX);
                router.running.credit_waiters.released_batch(
                    Some(&router.waiters),
                    &notify_scope,
                    &notify_counts,
                    free_usize,
                );
            }
        }),
    });
    router.send_deferred(router.route(&partition), request, wakes);
}

/// Releases credits on one shard lease of `scope` and wakes matching credit
/// waiters once durable.
pub(super) fn release(
    router: &Arc<Router>,
    (scope, shard_id): (&[u8], u64),
    ids: &[Vec<u8>],
    _now: Option<u64>,
) {
    let chunk_size = usize::try_from(MAX_CHUNK).unwrap_or(1);
    let mut wakes = WakeMask::default();
    for batch in ids.chunks(chunk_size) {
        release_batches(router, scope, vec![(shard_id, batch.to_vec())], &mut wakes);
    }
    router.flush_wakes(&mut wakes);
}

fn push_chunked_batches(
    batches: &mut Vec<(u64, Vec<Vec<u8>>)>,
    shard_id: u64,
    ids: Vec<Vec<u8>>,
    chunk_size: usize,
) {
    if ids.len() <= chunk_size {
        batches.push((shard_id, ids));
        return;
    }
    for chunk in ids.chunks(chunk_size) {
        batches.push((shard_id, chunk.to_vec()));
    }
}

/// The shards' credit releaser, grouping all credits of a scope across shard
/// leases into one batched release per scope.
pub(crate) fn releaser(router: Arc<OnceLock<Weak<Router>>>) -> Releases {
    Arc::new(move |credits| {
        let Some(router) = router.get().and_then(Weak::upgrade) else {
            return;
        };
        let mut by_scope: HashMap<Vec<u8>, HashMap<u64, Vec<Vec<u8>>>> = HashMap::new();
        for credit in credits {
            by_scope
                .entry(credit.scope)
                .or_default()
                .entry(credit.shard_id)
                .or_default()
                .push(credit.reservation_id);
        }
        let chunk_size = usize::try_from(MAX_CHUNK).unwrap_or(1);
        let mut wakes = WakeMask::default();
        for (scope, shards) in by_scope {
            let mut batches = Vec::with_capacity(shards.len());
            for (shard_id, ids) in shards {
                push_chunked_batches(&mut batches, shard_id, ids, chunk_size);
            }
            release_batches(&router, &scope, batches, &mut wakes);
        }
        router.flush_wakes(&mut wakes);
    })
}
