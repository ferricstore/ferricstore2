//! Governed claims and limit-credit releases (ADR-014 step 15), as
//! `ClaimDueAPI` and `Governance.LimitCache` run them.
//!
//! A governed claim first spends one credit per Flow it may take from the
//! limit's lease (on the shard the limit's scope routes to), then claims
//! with those credits, each claimed Flow stamped with one, and releases the
//! credits no Flow took. When no credit can be spent the claim answers
//! with no Flows if none could be claimed, and with the refusal otherwise.
//! An approximate limit spends through a node-local cache: a miss spends a
//! chunk (four times the claim, at most 1000) and keeps what the claim did
//! not use for the next claims, falling back to spending the claim's own
//! amount. Every step runs asynchronously via shard callbacks so concurrent
//! governed claims proceed in parallel without blocking the schedule thread.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock, Weak};

use wf_application::commands::flow::governance::Command as GovernanceCommand;
use wf_application::commands::flow::governance::limit::{self, Configuration, Fields, Op};
use wf_application::commands::flow::{FlowCommand, Term};
use wf_application::commands::queue::{ClaimFlows, ClaimedFlow, Partition, Reply, ServiceError};

use crate::supervision::shard::state::credit::CreditPool;
use crate::supervision::shard::{Done, Releases, Request};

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
mod park;
mod renew;
pub(crate) mod running;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod wait_tests;
mod waiters;

pub(in crate::composition) use admit::governed_claim_packed_with;
pub(crate) use cache::Cache;
pub(crate) use renew::renew_first;

pub(super) const MAX_CHUNK: u64 = 1_000;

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

pub(super) fn send_limit(router: &Router, scope: &[u8], command: limit::Command, done: Done<Term>) {
    let partition = Partition::parse(scope);
    router.send(
        router.route(&partition),
        Request::Flow {
            command: Box::new(FlowCommand::Governance(Box::new(GovernanceCommand::Limit(
                command,
            )))),
            partition,
            done,
        },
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

/// Runs [`claim::start`] with `ids`, releases any credits no Flow took, and
/// parks blocking empty claims via [`park::park_after_empty_claim`].
fn claim_with_credits(
    router: &Arc<Router>,
    mut request: ClaimFlows,
    governed: Governed,
    ids: Vec<Vec<u8>>,
    park_ctx: Option<park::EmptyPark>,
    reply: Reply<Vec<ClaimedFlow>>,
) {
    let scope = governed.scope.clone();
    let shard_id = governed.shard_id;
    let release_now = request.now_ms;
    let parked_orig = park_ctx.map(|ctx| {
        let explicit = request.governance.given.then_some(governed);
        (ctx, request.clone(), explicit)
    });
    request.limit = request.limit.min(ids.len());
    request.block_ms = None;
    let pool = Arc::new(CreditPool::new(scope.clone(), shard_id, ids));
    let release_pool = Arc::clone(&pool);
    let weak_router = Arc::downgrade(router);
    claim::start(
        router,
        request,
        Some(pool),
        Box::new(move |claimed| {
            let left = release_pool.left();
            if !left.is_empty()
                && let Some(router) = weak_router.upgrade()
            {
                release(&router, (&scope, shard_id), &left, release_now);
            }
            if let Some((ctx, orig_request, explicit)) = parked_orig
                && matches!(&claimed, Ok(flows) if flows.is_empty())
            {
                let Some(router) = weak_router.upgrade() else {
                    return reply(Err(ServiceError::Unavailable));
                };
                let task = park::ParkedGoverned {
                    router: weak_router,
                    cache: ctx.cache,
                    request: orig_request,
                    governed: explicit,
                    blocking: ctx.blocking,
                    reply,
                };
                return park::park_after_empty_claim(&router, task, ctx.arrival_epoch);
            }
            reply(claimed);
        }),
    );
}

/// Decoded `FLOW.LIMIT.SPEND` reply: reservation ids, lease expiry, remaining
/// shard lease credits, and global owner free credits.
pub(super) struct SpendReply {
    pub(super) ids: Vec<Vec<u8>>,
    pub(super) expires: u64,
    pub(super) lease_available: u64,
    pub(super) owner_free: u64,
}

fn term_u64(term: Option<&Term>) -> u64 {
    match term {
        Some(Term::Int(value)) => u64::try_from(*value).unwrap_or(0),
        _ => 0,
    }
}

/// Reads `lease.available` from a `FLOW.LIMIT.LEASE` or `FLOW.LIMIT.SPEND` reply.
pub(super) fn parse_lease_available(reply: &Term) -> u64 {
    term_u64(
        reply
            .get(b"lease")
            .and_then(|lease| lease.get(b"available")),
    )
}

/// Decodes a `FLOW.LIMIT.SPEND` reply into reservation ids, lease expiry, and
/// remaining capacity hints.
pub(super) fn parse_spend(reply: Result<Term, ServiceError>) -> Result<SpendReply, ServiceError> {
    let reply = reply?;
    let ids = match reply.get(b"reservation_ids") {
        Some(Term::List(ids)) => ids
            .iter()
            .filter_map(|id| match id {
                Term::Bin(id) => Some(id.clone()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    };
    let lease = reply.get(b"lease");
    let expires = term_u64(lease.and_then(|entry| entry.get(b"expires_at_ms")));
    let lease_available = term_u64(lease.and_then(|entry| entry.get(b"available")));
    let owner_free = term_u64(reply.get(b"owner").and_then(|owner| owner.get(b"free")));
    Ok(SpendReply {
        ids,
        expires,
        lease_available,
        owner_free,
    })
}

fn owner_free(reply: &Term) -> usize {
    match reply.get(b"free") {
        Some(Term::Int(free)) => usize::try_from(*free).unwrap_or(0),
        _ => 0,
    }
}

/// Releases credits on the limit's lease and wakes matching credit waiters
/// once each release batch completes durably.
pub(super) fn release(
    router: &Arc<Router>,
    (scope, shard_id): (&[u8], u64),
    ids: &[Vec<u8>],
    now: Option<u64>,
) {
    for batch in ids.chunks(usize::try_from(MAX_CHUNK).unwrap_or(1)) {
        let count = batch.len();
        let fields = Fields {
            amount: u64::try_from(count).unwrap_or(0),
            now_ms: now,
            ids: batch.to_vec(),
            ..Fields::default()
        };
        let command = limit::Command::internal(
            Op::Release,
            scope.to_vec(),
            shard_id,
            fields,
            Configuration::default(),
        );
        let weak_router = Arc::downgrade(router);
        let notify_scope = scope.to_vec();
        send_limit(
            router,
            scope,
            command,
            Box::new(move |result| {
                if let Ok(owner_view) = result
                    && let Some(router) = weak_router.upgrade()
                {
                    let free = owner_free(&owner_view);
                    router.running.credit_waiters.released(
                        Some(&router.waiters),
                        &notify_scope,
                        shard_id,
                        count,
                        free,
                    );
                }
            }),
        );
    }
}

/// The shards' credit releaser, routing through the router once it exists.
pub(crate) fn releaser(router: Arc<OnceLock<Weak<Router>>>) -> Releases {
    Arc::new(move |credits| {
        let Some(router) = router.get().and_then(Weak::upgrade) else {
            return;
        };
        let mut grouped: HashMap<(Vec<u8>, u64), Vec<Vec<u8>>> = HashMap::new();
        for credit in credits {
            grouped
                .entry((credit.scope, credit.shard_id))
                .or_default()
                .push(credit.reservation_id);
        }
        for ((scope, shard_id), ids) in grouped {
            release(&router, (&scope, shard_id), &ids, None);
        }
    })
}
