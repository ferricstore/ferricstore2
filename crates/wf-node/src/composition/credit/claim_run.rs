//! Async callback-driven state machine for one governed claim (ADR-014 step 15,
//! ADR-036, ADR-037):
//!
//! 1. **Spend phase:** approximate limits try the node-local cache synchronously
//!    (zero shard round-trips on hit), then coalesce concurrent misses through a
//!    single-flight async chunk spend guarded by [`FetchGuard`], falling back to
//!    strict spend; strict limits send an async spend and, when a policy's
//!    running limit auto-leases on demand, lease then retry spend.
//! 2. **Empty-check & wait phase:** on spend refusal, delegates to
//!    [`super::park::on_spend_refusal`] which fans out short-circuiting
//!    `Request::Peek` and parks blocking claims on empty queues or single-slot
//!    credit exhaustion. One refused by a full limit first asks for the places
//!    of Flows whose workers are lost ([`super::lost`]) and spends again.
//! 3. **Claim phase:** delegates to [`super::claim_with_credits`].

mod lease;

use std::sync::{Arc, Weak};
use std::time::Instant;

use wf_application::commands::queue::{ClaimFlows, ServiceError};

use crate::supervision::waiters::Woken;

use super::super::router::Router;
use super::cache::{self, Acquire, Cached};
use super::fetch;
use super::lost;
use super::park::{self, Blocking, EmptyPark, ParkedGoverned};
use super::waiters::{FreeProbeGuard, HeadProbeGuard};
use super::{
    Cache, ClaimReply, Governed, SpendReply, claim_with_credits, release, send_spend, spend_command,
};

pub(super) use lease::{has_free_capacity, is_owner_missing};

/// Retry and probe state carried across wakeup retries of a governed claim.
pub(super) struct RetryState {
    pub(super) blocking: Blocking,
    pub(super) credit_retried: bool,
    pub(super) orig_id: Option<u64>,
    pub(super) free_guard: Option<FreeProbeGuard>,
    pub(super) probe_guard: Option<HeadProbeGuard>,
    pub(super) woken: Option<Woken>,
}

pub(super) struct GovernedRun {
    router: Weak<Router>,
    cache: Cache,
    pub(super) request: ClaimFlows,
    pub(super) governed: Governed,
    pub(super) now: u64,
    pub(super) amount: u64,
    blocking: Blocking,
    arrival_epoch: u64,
    credit_epoch: Option<(u64, u64)>,
    credit_retried: bool,
    orig_id: Option<u64>,
    free_guard: Option<FreeProbeGuard>,
    probe_guard: Option<HeadProbeGuard>,
    lease_retries: u8,
    pub(super) chunk_leases: u8,
    /// Whether a refusal asks for the places of lost Flows first.
    pub(super) ask_for_lost: bool,
    woken: Option<Woken>,
    reply: ClaimReply,
}

impl GovernedRun {
    pub(super) fn upgrade_router(&self) -> Option<Arc<Router>> {
        self.router.upgrade()
    }

    pub(super) fn fail(self, error: ServiceError) {
        self.reply.fail(error);
    }

    /// When the leases of the Flows it claims end.
    pub(super) fn until(&self) -> u64 {
        self.now.saturating_add(self.request.lease_ms)
    }

    #[cfg(test)]
    pub(super) fn for_unit_test(
        cache: Cache,
        request: ClaimFlows,
        governed: Governed,
        now: u64,
        reply: ClaimReply,
    ) -> Box<Self> {
        let amount = u64::try_from(request.limit).unwrap_or(1).max(1);
        Box::new(Self {
            router: Weak::new(),
            cache,
            request,
            governed,
            now,
            amount,
            blocking: Blocking::No,
            arrival_epoch: 0,
            credit_epoch: None,
            credit_retried: false,
            orig_id: None,
            free_guard: None,
            probe_guard: None,
            lease_retries: 0,
            chunk_leases: 0,
            ask_for_lost: true,
            woken: None,
            reply,
        })
    }
}

/// Starts one governed claim asynchronously; `reply` is called once.
pub(super) fn start(
    router: &Arc<Router>,
    request: ClaimFlows,
    governed: Governed,
    cache: &Cache,
    wall: u64,
    reply: ClaimReply,
) {
    let blocking = Blocking::from_block_ms(request.block_ms);
    start_with(
        router,
        request,
        governed,
        cache,
        RetryState {
            blocking,
            credit_retried: false,
            orig_id: None,
            free_guard: None,
            probe_guard: None,
            woken: None,
        },
        wall,
        reply,
    );
}

/// Starts or retries a governed claim while preserving its original `blocking`
/// deadline, FIFO waiter rank, and active probe guards.
pub(super) fn start_with(
    router: &Arc<Router>,
    request: ClaimFlows,
    governed: Governed,
    cache: &Cache,
    retry: RetryState,
    wall: u64,
    reply: ClaimReply,
) {
    let RetryState {
        blocking,
        credit_retried,
        orig_id,
        free_guard,
        probe_guard,
        woken,
    } = retry;
    if blocking.is_expired(Instant::now()) || park::is_cancelled(&request) {
        drop(free_guard);
        drop(probe_guard);
        park::leave(router, woken.as_ref());
        return reply.empty();
    }
    let now = request.now_ms.unwrap_or(wall);
    let amount = u64::try_from(request.limit).unwrap_or(u64::MAX).max(1);
    let arrival_epoch = if blocking == Blocking::No {
        0
    } else {
        router.waiters.epoch_for(&request.flow_type)
    };
    if !governed.strict {
        let wanted = usize::try_from(amount).unwrap_or(usize::MAX);
        let lease = (governed.scope.as_slice(), governed.shard_id);
        let until = now.saturating_add(request.lease_ms);
        match cache::take_hit(cache, lease.0, lease.1, wanted, until) {
            Cached::Hit(ids) => {
                drop(free_guard);
                drop(probe_guard);
                let park_ctx = (blocking != Blocking::No).then(|| EmptyPark {
                    cache: Arc::clone(cache),
                    blocking,
                    arrival_epoch,
                    woken,
                });
                return claim_with_credits(router, request, governed, ids, park_ctx, reply);
            }
            Cached::Miss(lapsed) => release(router, lease, &lapsed, None),
        }
    }
    let has_waiters = router
        .running
        .credit_waiters
        .has_waiters(&governed.scope, governed.shard_id);
    let can_queue_directly = blocking == Blocking::Forever
        && request.limit == 1
        && request.now_ms.is_none()
        && !credit_retried
        && orig_id.is_none()
        && has_waiters;
    let (request, governed, reply, woken) = if can_queue_directly {
        match park::try_park_if_queued(router, (request, governed), cache, (blocking, woken), reply)
        {
            None => {
                drop(free_guard);
                drop(probe_guard);
                return;
            }
            Some(returned) => returned,
        }
    } else {
        (request, governed, reply, woken)
    };
    let skip_chunk = governed.strict || credit_retried || orig_id.is_some() || has_waiters;
    let run = Box::new(GovernedRun {
        router: Arc::downgrade(router),
        cache: Arc::clone(cache),
        request,
        governed,
        now,
        amount,
        blocking,
        arrival_epoch,
        credit_epoch: None,
        credit_retried,
        orig_id,
        free_guard,
        probe_guard,
        lease_retries: 0,
        chunk_leases: 0,
        ask_for_lost: true,
        woken,
        reply,
    });
    if skip_chunk {
        return spend_strict(router, run);
    }
    match cache::acquire(cache, run) {
        Acquire::Hit(run, ids) => claim_from_run(router, *run, ids),
        Acquire::Fetch(guard, chunk) => fetch::spend_chunk(router, guard, chunk),
        Acquire::Direct(run) => spend_strict(router, run),
        Acquire::Queued => {}
    }
}

fn capture_credit_epoch(router: &Router, run: &mut GovernedRun) {
    if run.blocking == Blocking::Forever && run.request.limit == 1 && !run.credit_retried {
        let ep = router
            .running
            .credit_waiters
            .epoch(&run.governed.scope, run.governed.shard_id);
        run.credit_epoch = Some(ep);
    }
}

pub(super) fn spend_strict(router: &Arc<Router>, mut run: Box<GovernedRun>) {
    capture_credit_epoch(router, &mut run);
    let command = spend_command(
        &run.governed,
        run.amount,
        (run.request.now_ms, run.request.lease_ms),
    );
    let scope = run.governed.scope.clone();
    send_spend(
        router,
        &scope,
        command,
        Box::new(move |result| after_strict_spend(run, result)),
    );
}

fn complete_strict_spend(router: &Arc<Router>, mut run: Box<GovernedRun>, spent: SpendReply) {
    // Release `free_guard` first so this completed spend does not reduce
    // available sibling wakeup budget when cascading remaining free credits.
    run.free_guard = None;
    let lease_avail = usize::try_from(spent.lease_available).unwrap_or(usize::MAX);
    let owner_free = usize::try_from(spent.owner_free).unwrap_or(usize::MAX);
    if lease_avail > 0 || owner_free > 0 {
        router.running.credit_waiters.wake_available(
            Some(&router.waiters),
            &run.governed.scope,
            run.governed.shard_id,
            lease_avail,
            owner_free,
        );
    }
    claim_from_run(router, *run, spent.ids);
}

fn after_strict_spend(run: Box<GovernedRun>, result: Result<SpendReply, ServiceError>) {
    let Some(router) = run.router.upgrade() else {
        return run.reply.fail(ServiceError::Unavailable);
    };
    match result {
        Ok(spent) => complete_strict_spend(&router, run, spent),
        Err(error) if run.governed.auto.is_none() => handle_spend_refusal(&router, run, error),
        Err(error) if park::is_credit_exhausted(&error) && !has_free_capacity(&error) => {
            handle_spend_refusal(&router, run, error);
        }
        Err(_) => lease::auto_lease(&router, run),
    }
}

pub(super) fn handle_spend_refusal(
    router: &Arc<Router>,
    run: Box<GovernedRun>,
    error: ServiceError,
) {
    if run.ask_for_lost && park::is_credit_exhausted(&error) {
        return lost::give_back(router, run, error);
    }
    let until = run.until();
    let GovernedRun {
        router: weak_router,
        cache,
        request,
        governed,
        blocking,
        arrival_epoch,
        credit_epoch,
        orig_id,
        free_guard,
        probe_guard,
        woken,
        reply,
        ..
    } = *run;
    let error = match error {
        ServiceError::Governance(mut denial) if governed.auto.is_some() => {
            if !governed.strict {
                let lease = (governed.scope.as_slice(), governed.shard_id);
                let ahead = cache::kept(&cache, lease, until);
                denial.leased = denial.leased.saturating_add(ahead);
            }
            ServiceError::Governance(Box::new(denial.with_leased_as_free()))
        }
        error => error,
    };
    let scope = governed.scope.clone();
    let shard_id = governed.shard_id;
    let explicit = request.governance.given.then_some(governed);
    let task = ParkedGoverned {
        router: weak_router,
        cache,
        request,
        governed: explicit,
        blocking,
        orig_id,
        free_guard,
        probe_guard,
        woken,
        reply,
    };
    park::on_spend_refusal(
        router,
        task,
        (scope, shard_id),
        (arrival_epoch, credit_epoch),
        error,
    );
}

pub(super) fn claim_from_run(router: &Arc<Router>, run: GovernedRun, ids: Vec<Vec<u8>>) {
    let GovernedRun {
        cache,
        request,
        governed,
        blocking,
        arrival_epoch,
        free_guard,
        probe_guard,
        woken,
        reply,
        ..
    } = run;
    drop(free_guard);
    drop(probe_guard);
    let park_ctx = (blocking != Blocking::No).then_some(EmptyPark {
        cache,
        blocking,
        arrival_epoch,
        woken,
    });
    claim_with_credits(router, request, governed, ids, park_ctx, reply);
}
