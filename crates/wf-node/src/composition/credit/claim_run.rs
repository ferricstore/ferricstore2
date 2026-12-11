//! Async callback-driven state machine for one governed claim (ADR-014 step 15,
//! ADR-036):
//!
//! 1. **Spend phase:** approximate limits try the node-local cache synchronously
//!    (zero shard round-trips on hit), then coalesce concurrent misses through a
//!    single-flight async chunk spend, falling back to strict spend; strict
//!    limits send an async spend and, when a policy's running limit auto-leases
//!    on demand, lease then retry spend.
//! 2. **Empty-check phase:** on spend refusal, fan out async `Request::Peek`
//!    across holder shards via [`super::empty::check`].
//! 3. **Claim phase:** run [`claim::start`] with the spent [`CreditPool`] and
//!    release any credits no Flow took before forwarding the reply.

use std::sync::{Arc, Weak};

use wf_application::commands::flow::Term;
use wf_application::commands::flow::effect::denial::Field;
use wf_application::commands::flow::governance::limit::{self, Configuration, Fields, Op};
use wf_application::commands::queue::{ClaimFlows, ClaimedFlow, Reply, ServiceError};

use crate::supervision::shard::state::credit::CreditPool;

use super::super::claim;
use super::super::router::Router;
use super::cache::{self, Acquire, FailAction, Fulfilled};
use super::{Cache, Governed, MAX_CHUNK, configuration, empty, parse_spend, release, send_limit};

/// Bounded retries when another concurrent worker takes a freshly auto-leased
/// credit while the limit owner still reports free capacity.
const MAX_AUTO_LEASE_RETRIES: u8 = 32;

pub(super) struct GovernedRun {
    router: Weak<Router>,
    request: ClaimFlows,
    pub(super) governed: Governed,
    pub(super) now: u64,
    pub(super) amount: u64,
    lease_retries: u8,
    reply: Reply<Vec<ClaimedFlow>>,
}

/// Starts one governed claim asynchronously; `reply` is called once.
pub(super) fn start(
    router: &Arc<Router>,
    request: ClaimFlows,
    governed: Governed,
    cache: &Cache,
    wall: u64,
    reply: Reply<Vec<ClaimedFlow>>,
) {
    let now = request.now_ms.unwrap_or(wall);
    let amount = u64::try_from(request.limit).unwrap_or(u64::MAX).max(1);
    if !governed.strict {
        let wanted = usize::try_from(amount).unwrap_or(usize::MAX);
        if let Some(ids) = cache::take_hit(cache, &governed.scope, governed.shard_id, wanted, now) {
            return claim_with_credits(
                router,
                request,
                (governed.scope, governed.shard_id),
                ids,
                reply,
            );
        }
    }
    let strict = governed.strict;
    let run = Box::new(GovernedRun {
        router: Arc::downgrade(router),
        request,
        governed,
        now,
        amount,
        lease_retries: 0,
        reply,
    });
    if strict {
        return spend_strict(router, run);
    }
    match cache::acquire(cache, run) {
        Acquire::Hit(run, ids) => claim_from_run(router, *run, ids),
        Acquire::Fetch(run, chunk) => spend_chunk(router, Arc::clone(cache), run, chunk),
        Acquire::Direct(run) => spend_strict(router, run),
        Acquire::Queued => {}
    }
}

fn spend_command(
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

fn spend_chunk(router: &Arc<Router>, cache: Cache, run: Box<GovernedRun>, chunk: u64) {
    let command = spend_command(
        &run.governed,
        chunk,
        (run.request.now_ms, run.request.lease_ms),
    );
    let scope = run.governed.scope.clone();
    send_limit(
        router,
        &scope,
        command,
        Box::new(move |result| after_chunk_spend(cache, run, chunk, result)),
    );
}

fn after_chunk_spend(
    cache: Cache,
    run: Box<GovernedRun>,
    attempt: u64,
    result: Result<Term, ServiceError>,
) {
    let Some(router) = run.router.upgrade() else {
        let waiters = cache::abort_fetch(&cache, &run.governed.scope, run.governed.shard_id);
        (run.reply)(Err(ServiceError::Unavailable));
        for waiter in waiters {
            (waiter.reply)(Err(ServiceError::Unavailable));
        }
        return;
    };
    match parse_spend(result) {
        Ok((ids, expires)) => {
            let Fulfilled {
                ready,
                next,
                fallback,
            } = cache::complete_fetch(&cache, run, ids, expires);
            for (ready_run, ready_ids) in ready {
                claim_from_run(&router, ready_run, ready_ids);
            }
            if let Some((next_leader, batch)) = next {
                spend_chunk(&router, cache, next_leader, batch);
            }
            for fallback_run in fallback {
                spend_strict(&router, Box::new(fallback_run));
            }
        }
        Err(error) => {
            let allow_bisect = matches!(error, ServiceError::Governance(_));
            match cache::fail_fetch(
                &cache,
                &run.governed.scope,
                run.governed.shard_id,
                (attempt, run.amount),
                allow_bisect,
            ) {
                FailAction::Retry(smaller) => spend_chunk(&router, cache, run, smaller),
                FailAction::Fallback(waiters) => {
                    spend_strict(&router, run);
                    for waiter in waiters {
                        spend_strict(&router, Box::new(waiter));
                    }
                }
            }
        }
    }
}

fn spend_strict(router: &Arc<Router>, run: Box<GovernedRun>) {
    let command = spend_command(
        &run.governed,
        run.amount,
        (run.request.now_ms, run.request.lease_ms),
    );
    let scope = run.governed.scope.clone();
    send_limit(
        router,
        &scope,
        command,
        Box::new(move |result| after_strict_spend(run, result)),
    );
}

fn after_strict_spend(run: Box<GovernedRun>, result: Result<Term, ServiceError>) {
    let Some(router) = run.router.upgrade() else {
        return (run.reply)(Err(ServiceError::Unavailable));
    };
    match parse_spend(result) {
        Ok((ids, _)) => claim_from_run(&router, *run, ids),
        Err(error) if run.governed.auto.is_none() => {
            let GovernedRun { request, reply, .. } = *run;
            empty::check(&router, request, error, reply);
        }
        Err(_) => auto_lease(&router, run),
    }
}

fn auto_lease(router: &Arc<Router>, run: Box<GovernedRun>) {
    let Some(auto) = &run.governed.auto else {
        let GovernedRun { request, reply, .. } = *run;
        return empty::check(router, request, ServiceError::Unavailable, reply);
    };
    let fields = Fields {
        amount: run.amount.max(auto.lease_size).clamp(1, MAX_CHUNK),
        ttl_ms: Some(run.request.lease_ms),
        now_ms: run.request.now_ms,
        configuration: configuration(&run.governed),
        ..Fields::default()
    };
    let command = limit::Command::internal(
        Op::Lease,
        run.governed.scope.clone(),
        run.governed.shard_id,
        fields,
        Configuration::default(),
    );
    let scope = run.governed.scope.clone();
    send_limit(
        router,
        &scope,
        command,
        Box::new(move |result| after_auto_lease(run, result)),
    );
}

fn after_auto_lease(run: Box<GovernedRun>, result: Result<Term, ServiceError>) {
    let Some(router) = run.router.upgrade() else {
        return (run.reply)(Err(ServiceError::Unavailable));
    };
    match result {
        Ok(_) => spend_after_lease(&router, run),
        Err(error) => {
            let GovernedRun { request, reply, .. } = *run;
            empty::check(&router, request, error, reply);
        }
    }
}

fn spend_after_lease(router: &Arc<Router>, run: Box<GovernedRun>) {
    let command = spend_command(
        &run.governed,
        run.amount,
        (run.request.now_ms, run.request.lease_ms),
    );
    let scope = run.governed.scope.clone();
    send_limit(
        router,
        &scope,
        command,
        Box::new(move |result| after_retry_spend(run, result)),
    );
}

fn has_free_capacity(error: &ServiceError) -> bool {
    let ServiceError::Governance(denial) = error else {
        return false;
    };
    denial
        .fields
        .iter()
        .any(|(key, value)| *key == "free" && matches!(value, Field::Int(free) if *free > 0))
}

fn after_retry_spend(mut run: Box<GovernedRun>, result: Result<Term, ServiceError>) {
    let Some(router) = run.router.upgrade() else {
        return (run.reply)(Err(ServiceError::Unavailable));
    };
    match parse_spend(result) {
        Ok((ids, _)) => claim_from_run(&router, *run, ids),
        Err(error)
            if run.amount <= MAX_CHUNK
                && run.lease_retries < MAX_AUTO_LEASE_RETRIES
                && has_free_capacity(&error) =>
        {
            run.lease_retries = run.lease_retries.saturating_add(1);
            auto_lease(&router, run);
        }
        Err(error) => {
            let GovernedRun { request, reply, .. } = *run;
            empty::check(&router, request, error, reply);
        }
    }
}

fn claim_from_run(router: &Arc<Router>, run: GovernedRun, ids: Vec<Vec<u8>>) {
    let GovernedRun {
        request,
        governed,
        reply,
        ..
    } = run;
    claim_with_credits(
        router,
        request,
        (governed.scope, governed.shard_id),
        ids,
        reply,
    );
}

fn claim_with_credits(
    router: &Arc<Router>,
    mut request: ClaimFlows,
    (scope, shard_id): (Vec<u8>, u64),
    ids: Vec<Vec<u8>>,
    reply: Reply<Vec<ClaimedFlow>>,
) {
    let release_now = request.now_ms;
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
            reply(claimed);
        }),
    );
}
