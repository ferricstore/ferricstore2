//! Single-flight chunk spend and fair-share `Op::Lease` driver for approximate
//! governed limits (ADR-014 step 15, ADR-037).

use std::sync::Arc;

use wf_application::commands::flow::Term;
use wf_application::commands::queue::ServiceError;

use super::super::router::Router;
use super::cache::{self, FailAction, FetchGuard, Fulfilled, FulfilledNext};
use super::claim_run::{self, GovernedRun};
use super::{lease_command, parse_lease_available, parse_spend, send_limit, spend_command};

/// Bounded single-flight `Op::Lease` attempts per fetch turn.
const MAX_CHUNK_LEASES: u8 = 4;

/// Dispatches an async chunk `Op::Spend` while holding the single-flight guard.
pub(super) fn spend_chunk(router: &Arc<Router>, guard: FetchGuard, chunk: u64) {
    let Some(run) = guard.run() else {
        return;
    };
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
        Box::new(move |result| after_chunk_spend(guard, chunk, result)),
    );
}

/// Dispatches one coalesced fair-share `Op::Lease` for `(scope, shard_id)`
/// while keeping queued waiters coalesced behind `guard`.
pub(super) fn lease_for_chunk(router: &Arc<Router>, mut guard: FetchGuard) {
    let Some(run) = guard.run_mut() else {
        return;
    };
    run.chunk_leases = run.chunk_leases.saturating_add(1);
    let Some(run) = guard.run() else {
        return;
    };
    let lease_amount = cache::lease_amount_for_fetch(guard.cache(), run);
    let command = lease_command(
        &run.governed,
        lease_amount,
        (run.request.now_ms, run.request.lease_ms),
    );
    let scope = run.governed.scope.clone();
    send_limit(
        router,
        &scope,
        command,
        Box::new(move |result| after_chunk_lease(guard, result)),
    );
}

fn after_chunk_lease(guard: FetchGuard, result: Result<Term, ServiceError>) {
    let Some(router) = guard.run().and_then(GovernedRun::upgrade_router) else {
        return;
    };
    if let Ok(reply) = result {
        let Some(run) = guard.run() else {
            return;
        };
        let available = parse_lease_available(&reply);
        let batch = cache::spend_batch_after_lease(guard.cache(), run, available);
        spend_chunk(&router, guard, batch);
    } else {
        let Some((cache, run)) = guard.disarm() else {
            return;
        };
        let FailAction::Fallback(leader, waiters) = cache::fail_fetch(&cache, run, 0, false) else {
            return;
        };
        claim_run::spend_strict(&router, leader);
        for waiter in waiters {
            claim_run::spend_strict(&router, Box::new(waiter));
        }
    }
}

fn after_chunk_spend(guard: FetchGuard, attempt: u64, result: Result<Term, ServiceError>) {
    let Some(router) = guard.run().and_then(GovernedRun::upgrade_router) else {
        // Dropping `guard` while still armed clears `in_flight` and resolves
        // the leader and every queued waiter with `ServiceError::Unavailable`.
        return;
    };
    match parse_spend(result) {
        Ok(spent) => {
            let Some((cache, run)) = guard.disarm() else {
                return;
            };
            let Fulfilled {
                ready,
                next,
                fallback,
            } = cache::complete_fetch(&cache, run, spent);
            for (ready_run, ready_ids) in ready {
                claim_run::claim_from_run(&router, ready_run, ready_ids);
            }
            match next {
                FulfilledNext::None => {}
                FulfilledNext::Spend(next_guard, batch) => spend_chunk(&router, next_guard, batch),
                FulfilledNext::Lease(next_guard) => lease_for_chunk(&router, next_guard),
            }
            for fallback_run in fallback {
                claim_run::spend_strict(&router, Box::new(fallback_run));
            }
        }
        Err(error) => {
            if let Some(run) = guard.run()
                && run.governed.auto.is_some()
                && run.chunk_leases < MAX_CHUNK_LEASES
                && (claim_run::has_free_capacity(&error) || claim_run::is_owner_missing(&error))
            {
                return lease_for_chunk(&router, guard);
            }
            let Some((cache, run)) = guard.disarm() else {
                return;
            };
            let allow_bisect = matches!(error, ServiceError::Governance(_));
            match cache::fail_fetch(&cache, run, attempt, allow_bisect) {
                FailAction::Retry(retry_guard, smaller) => {
                    spend_chunk(&router, retry_guard, smaller);
                }
                FailAction::Fallback(leader, waiters) => {
                    claim_run::spend_strict(&router, leader);
                    for waiter in waiters {
                        claim_run::spend_strict(&router, Box::new(waiter));
                    }
                }
            }
        }
    }
}
