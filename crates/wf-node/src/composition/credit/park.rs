//! Governed claim parking and wakeup coordination (ADR-014 step 15, ADR-037).

mod credit;
mod state;

use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use wf_application::commands::queue::{ClaimFlows, Partition, ServiceError};

use crate::supervision::waiters::{Parked, Wake, Woken};

use super::super::router::Router;
use super::claim_run::{self, RetryState};
use super::empty::{self, EmptyOutcome};
use super::waiters::{FreeProbeGuard, HeadProbeGuard};
use super::{Cache, ClaimReply, Governed, running, wall_ms};

pub(super) use credit::try_park_if_queued;
pub(super) use state::{Blocking, EmptyPark, has_holder_shards, is_cancelled, is_credit_exhausted};
#[cfg(test)]
pub(super) use state::{CREDIT_WAIT_KEY_A, CREDIT_WAIT_KEY_B, credit_wait_key};
use state::{parse_partitions, remaining_block_ms};

/// Captured state of a parked governed claim, resumed at most once.
pub(super) struct ParkedGoverned {
    pub(super) router: Weak<Router>,
    pub(super) cache: Cache,
    pub(super) request: ClaimFlows,
    pub(super) governed: Option<Governed>,
    pub(super) blocking: Blocking,
    pub(super) orig_id: Option<u64>,
    pub(super) free_guard: Option<FreeProbeGuard>,
    pub(super) probe_guard: Option<HeadProbeGuard>,
    /// The arrival that woke it last.
    pub(super) woken: Option<Woken>,
    pub(super) reply: ClaimReply,
}

impl ParkedGoverned {
    pub(super) fn new(
        router: Weak<Router>,
        cache: Cache,
        request: ClaimFlows,
        governed: Option<Governed>,
        blocking: Blocking,
        reply: ClaimReply,
    ) -> Self {
        Self {
            router,
            cache,
            request,
            governed,
            blocking,
            orig_id: None,
            free_guard: None,
            probe_guard: None,
            woken: None,
            reply,
        }
    }

    /// Ends the claim without another look: what it was woken for goes to the
    /// next waiter.
    pub(super) fn end_unseen(self, router: &Router) {
        leave(router, self.woken.as_ref());
        self.reply.empty();
    }

    fn clear_credit_probes(&mut self) {
        self.orig_id = None;
        self.free_guard = None;
        self.probe_guard = None;
    }

    pub(super) fn resume(self, wake: &Wake) {
        self.resume_with(wake, false);
    }

    /// Peeks first on empty-park `Wake::Retry` (O(1) holders, then read-only
    /// `empty::check`) and spends credits only if claimable work exists.
    pub(super) fn resume_after_empty_park(mut self, wake: Wake) {
        self.woken = match wake {
            Wake::Retry => None,
            Wake::Arrived(woken) => Some(woken),
            over => return self.resume_with(&over, false),
        };
        let Some(router) = self.router.upgrade() else {
            return self.reply.fail(ServiceError::Unavailable);
        };
        if let Err(error) = router.serving() {
            return self.reply.fail(error);
        }
        if self.blocking.is_expired(Instant::now()) || is_cancelled(&self.request) {
            return self.end_unseen(&router);
        }
        if self.governed.is_none() && !running::is_governed(&router.running, &self.request) {
            leave(&router, self.woken.as_ref());
            let mut request = self.request;
            request.block_ms = remaining_block_ms(self.blocking);
            return self.reply.claim_ungoverned(&router, request);
        }
        let next_epoch = router.waiters.epoch_for(&self.request.flow_type);
        if !has_holder_shards(&router, &self.request) {
            return park_empty(&router, self, next_epoch, None);
        }
        let weak_router = Arc::downgrade(&router);
        let request_ref = self.request.clone();
        empty::check(
            &router,
            &request_ref,
            ServiceError::Unavailable,
            Box::new(move |outcome| {
                let Some(router) = weak_router.upgrade() else {
                    return self.reply.fail(ServiceError::Unavailable);
                };
                match outcome {
                    EmptyOutcome::Empty { wait_ms } => {
                        park_empty(&router, self, next_epoch, wait_ms);
                    }
                    EmptyOutcome::NonEmpty(_) => self.resume_with(&Wake::Retry, false),
                }
            }),
        );
    }

    pub(super) fn resume_with(self, wake: &Wake, credit_retried: bool) {
        let Self {
            router,
            cache,
            mut request,
            governed,
            blocking,
            orig_id,
            free_guard,
            probe_guard,
            woken,
            reply,
        } = self;
        match wake {
            Wake::Retry | Wake::Arrived(_) => {
                let Some(router) = router.upgrade() else {
                    return reply.fail(ServiceError::Unavailable);
                };
                if let Err(error) = router.serving() {
                    return reply.fail(error);
                }
                if blocking.is_expired(Instant::now()) || is_cancelled(&request) {
                    leave(&router, woken.as_ref());
                    return reply.empty();
                }
                let resolved = match governed {
                    Some(explicit) => Some(explicit),
                    None => running::governed(&router.running, &request, router.shards.len()),
                };
                if let Some(governed) = resolved {
                    claim_run::start_with(
                        &router,
                        request,
                        governed,
                        &cache,
                        RetryState {
                            blocking,
                            credit_retried,
                            orig_id,
                            free_guard,
                            probe_guard,
                            woken,
                        },
                        wall_ms(),
                        reply,
                    );
                } else {
                    drop(free_guard);
                    drop(probe_guard);
                    leave(&router, woken.as_ref());
                    request.block_ms = remaining_block_ms(blocking);
                    reply.claim_ungoverned(&router, request);
                }
            }
            Wake::Expired | Wake::Cancelled => {
                if let Some(router) = router.upgrade() {
                    leave(&router, woken.as_ref());
                }
                reply.empty();
            }
            Wake::Stopped => reply.fail(ServiceError::Unavailable),
            Wake::Full => reply.fail(ServiceError::TooManyWaiting),
        }
    }
}

/// Wakes the next waiter for the Flow a claim was `woken` for, if any, and did
/// not look for (ADR-013).
pub(super) fn leave(router: &Router, woken: Option<&Woken>) {
    if let Some(woken) = woken {
        router.waiters.pass_on(&woken.arrival);
    }
}

/// Parks a blocking governed claim whose queue is currently empty directly on
/// [`Router::waiters`] while holding zero credits.
pub(super) fn park_empty(
    router: &Arc<Router>,
    mut task: ParkedGoverned,
    arrival_epoch: u64,
    wait_ms: Option<u64>,
) {
    task.clear_credit_probes();
    if let Err(error) = router.serving() {
        return task.reply.fail(error);
    }
    let now = Instant::now();
    if task.blocking.is_expired(now) || is_cancelled(&task.request) {
        return task.end_unseen(router);
    }
    let deadline = task.blocking.deadline();
    let due = wait_ms.and_then(|ms| now.checked_add(Duration::from_millis(ms)));
    let partitions = parse_partitions(&task.request).map(Arc::<[Partition]>::from);
    let request_ref = task.request.clone();
    let woken = task.woken.take();
    let parked = Parked::for_claim(
        &request_ref,
        partitions,
        arrival_epoch,
        (deadline, due, woken),
        Box::new(move |wake| task.resume_after_empty_park(wake)),
    );
    router.waiters.park(parked);
}

/// Checks whether a blocking governed claim that claimed zero Flows has any
/// future-scheduled Flows to wake for, then parks it on [`Router::waiters`].
pub(super) fn park_after_empty_claim(
    router: &Arc<Router>,
    mut task: ParkedGoverned,
    arrival_epoch: u64,
) {
    task.clear_credit_probes();
    let weak_router = Arc::downgrade(router);
    let request_ref = task.request.clone();
    empty::check(
        router,
        &request_ref,
        ServiceError::Unavailable,
        Box::new(move |outcome| {
            let Some(router) = weak_router.upgrade() else {
                return task.reply.fail(ServiceError::Unavailable);
            };
            let wait_ms = match outcome {
                EmptyOutcome::Empty { wait_ms } => wait_ms,
                EmptyOutcome::NonEmpty(_) => Some(0),
            };
            park_empty(&router, task, arrival_epoch, wait_ms);
        }),
    );
}

/// Handles a spend refusal after checking whether any holder shard actually
/// has claimable Flows: answers empty/error for non-blocking claims, parks on
/// `router.waiters` for empty blocking claims, or parks on `CreditWaiters` for
/// indefinite single-slot credit exhaustion.
pub(super) fn on_spend_refusal(
    router: &Arc<Router>,
    mut task: ParkedGoverned,
    (scope, shard_id): (Vec<u8>, u64),
    (arrival_epoch, credit_epoch): (u64, Option<(u64, u64)>),
    error: ServiceError,
) {
    let blocking = task.blocking;
    if blocking == Blocking::No {
        task.clear_credit_probes();
        let request = task.request;
        let reply = task.reply;
        return empty::check(
            router,
            &request,
            error,
            Box::new(move |outcome| match outcome {
                EmptyOutcome::Empty { .. } => reply.empty(),
                EmptyOutcome::NonEmpty(error) => reply.fail(error),
            }),
        );
    }
    if blocking == Blocking::Forever && task.request.limit == 1 && is_credit_exhausted(&error) {
        if !has_holder_shards(router, &task.request) {
            return park_empty(router, task, arrival_epoch, None);
        }
        return credit::park_exhausted(router, task, scope, shard_id, credit_epoch);
    }
    task.clear_credit_probes();
    let weak_router = task.router.clone();
    let request_ref = task.request.clone();
    empty::check(
        router,
        &request_ref,
        error,
        Box::new(move |outcome| {
            let Some(router) = weak_router.upgrade() else {
                return task.reply.fail(ServiceError::Unavailable);
            };
            match outcome {
                EmptyOutcome::Empty { wait_ms } => {
                    park_empty(&router, task, arrival_epoch, wait_ms);
                }
                EmptyOutcome::NonEmpty(error) => task.reply.fail(error),
            }
        }),
    );
}
