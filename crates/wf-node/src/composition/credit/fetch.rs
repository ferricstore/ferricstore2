//! Single-flight chunk spend and `Op::Lease` driver for approximate
//! governed limits (ADR-014 step 15, ADR-037).

use std::sync::Arc;

use wf_application::commands::queue::ServiceError;

use super::super::router::Router;
use super::cache::{self, FailAction, FetchGuard, Fulfilled, FulfilledNext};
use super::claim_run::{self, GovernedRun};
use super::{SpendReply, lease_command, release, send_lease, send_spend, spend_command};

/// Bounded single-flight `Op::Lease` attempts per fetch turn.
const MAX_CHUNK_LEASES: u8 = 4;

/// Dispatches an async chunk `Op::Spend` while holding the single-flight guard.
pub(super) fn spend_chunk(router: &Arc<Router>, guard: FetchGuard, chunk: u64) {
    let Some(run) = guard.run() else {
        return;
    };
    // The limit's lease lasts twice as long as this claim's, so that claims as
    // long find the credits left over good for as long again.
    let command = spend_command(
        &run.governed,
        chunk,
        (run.request.now_ms, run.request.lease_ms.saturating_mul(2)),
    );
    let scope = run.governed.scope.clone();
    send_spend(
        router,
        &scope,
        command,
        Box::new(move |result| after_chunk_spend(guard, chunk, result)),
    );
}

/// Dispatches one coalesced `Op::Lease` for `(scope, shard_id)`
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
    send_lease(
        router,
        &scope,
        command,
        Box::new(move |result| after_chunk_lease(guard, &result)),
    );
}

fn after_chunk_lease(guard: FetchGuard, result: &Result<(u64, u64), ServiceError>) {
    let Some(router) = guard.run().and_then(GovernedRun::upgrade_router) else {
        return;
    };
    if let Ok((available, _free)) = result {
        let Some(run) = guard.run() else {
            return;
        };
        let batch = cache::spend_batch_after_lease(guard.cache(), run, *available);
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

fn after_chunk_spend(guard: FetchGuard, attempt: u64, result: Result<SpendReply, ServiceError>) {
    let Some(router) = guard.run().and_then(GovernedRun::upgrade_router) else {
        // Dropping `guard` while still armed clears `in_flight` and resolves
        // the leader and every queued waiter with `ServiceError::Unavailable`.
        return;
    };
    match result {
        Ok(spent) => {
            let Some((cache, run)) = guard.disarm() else {
                return;
            };
            let scope = run.governed.scope.clone();
            let shard_id = run.governed.shard_id;
            let lease_avail = usize::try_from(spent.lease_available).unwrap_or(usize::MAX);
            let owner_free = usize::try_from(spent.owner_free).unwrap_or(usize::MAX);
            let Fulfilled {
                ready,
                cached_remaining,
                next,
                fallback,
                lapsed,
            } = cache::complete_fetch(&cache, run, spent);
            release(&router, (&scope, shard_id), &lapsed, None);
            for (ready_run, ready_ids) in ready {
                claim_run::claim_from_run(&router, ready_run, ready_ids);
            }
            match next {
                FulfilledNext::None => {
                    let avail = cached_remaining.max(lease_avail);
                    if avail > 0 || owner_free > 0 {
                        router.running.credit_waiters.wake_available(
                            Some(&router.waiters),
                            &scope,
                            shard_id,
                            avail,
                            owner_free,
                        );
                    }
                }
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
