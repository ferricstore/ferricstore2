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
//!    credit exhaustion.
//! 3. **Claim phase:** delegates to [`super::claim_with_credits`].

use std::sync::{Arc, Weak};
use std::time::Instant;

use wf_application::commands::flow::Term;
use wf_application::commands::flow::effect::denial::Field;
use wf_application::commands::queue::{ClaimFlows, ClaimedFlow, Reply, ServiceError};

use super::super::router::Router;
use super::cache::{self, Acquire};
use super::fetch;
use super::park::{self, Blocking, EmptyPark, ParkedGoverned};
use super::{
    Cache, Governed, MAX_CHUNK, claim_with_credits, lease_command, parse_spend, send_limit,
    spend_command,
};

/// Bounded retries when another concurrent worker takes a freshly auto-leased
/// credit while the limit owner still reports free capacity.
const MAX_AUTO_LEASE_RETRIES: u8 = 32;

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
    lease_retries: u8,
    pub(super) chunk_leases: u8,
    reply: Reply<Vec<ClaimedFlow>>,
}

impl GovernedRun {
    pub(super) fn upgrade_router(&self) -> Option<Arc<Router>> {
        self.router.upgrade()
    }

    pub(super) fn fail(self, error: ServiceError) {
        (self.reply)(Err(error));
    }

    #[cfg(test)]
    pub(super) fn for_unit_test(
        cache: Cache,
        request: ClaimFlows,
        governed: Governed,
        now: u64,
        reply: Reply<Vec<ClaimedFlow>>,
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
            lease_retries: 0,
            chunk_leases: 0,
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
    reply: Reply<Vec<ClaimedFlow>>,
) {
    let blocking = Blocking::from_block_ms(request.block_ms);
    start_with(
        router,
        request,
        governed,
        cache,
        (blocking, false),
        wall,
        reply,
    );
}

/// Starts or retries a governed claim while preserving its original `blocking`
/// deadline.
pub(super) fn start_with(
    router: &Arc<Router>,
    request: ClaimFlows,
    governed: Governed,
    cache: &Cache,
    (blocking, credit_retried): (Blocking, bool),
    wall: u64,
    reply: Reply<Vec<ClaimedFlow>>,
) {
    if blocking.is_expired(Instant::now()) || park::is_cancelled(&request) {
        return reply(Ok(Vec::new()));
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
        if let Some(ids) = cache::take_hit(cache, &governed.scope, governed.shard_id, wanted, now) {
            let park_ctx = (blocking != Blocking::No).then(|| EmptyPark {
                cache: Arc::clone(cache),
                blocking,
                arrival_epoch,
            });
            return claim_with_credits(router, request, governed, ids, park_ctx, reply);
        }
    }
    let skip_chunk = governed.strict
        || credit_retried
        || router
            .running
            .credit_waiters
            .has_waiters(&governed.scope, governed.shard_id);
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
        lease_retries: 0,
        chunk_leases: 0,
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
        Ok(spent) => claim_from_run(&router, *run, spent.ids),
        Err(error) if run.governed.auto.is_none() => handle_spend_refusal(&router, run, error),
        Err(error) if park::is_credit_exhausted(&error) && !has_free_capacity(&error) => {
            handle_spend_refusal(&router, run, error);
        }
        Err(_) => auto_lease(&router, run),
    }
}

fn auto_lease(router: &Arc<Router>, run: Box<GovernedRun>) {
    let Some(auto) = &run.governed.auto else {
        return handle_spend_refusal(router, run, ServiceError::Unavailable);
    };
    let command = lease_command(
        &run.governed,
        run.amount.max(auto.lease_size),
        (run.request.now_ms, run.request.lease_ms),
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
        Err(error) => handle_spend_refusal(&router, run, error),
    }
}

fn spend_after_lease(router: &Arc<Router>, mut run: Box<GovernedRun>) {
    capture_credit_epoch(router, &mut run);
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

pub(super) fn has_free_capacity(error: &ServiceError) -> bool {
    let ServiceError::Governance(denial) = error else {
        return false;
    };
    denial
        .fields
        .iter()
        .any(|(key, value)| *key == "free" && matches!(value, Field::Int(free) if *free > 0))
}

/// Whether a spend found no limit owner yet: a policy running limit's first
/// lease creates it (`decide.rs`), so the spend should lease, not fall back.
pub(super) fn is_owner_missing(error: &ServiceError) -> bool {
    matches!(error, ServiceError::Rejected(text) if text == "ERR flow limit not found")
}

fn after_retry_spend(mut run: Box<GovernedRun>, result: Result<Term, ServiceError>) {
    let Some(router) = run.router.upgrade() else {
        return (run.reply)(Err(ServiceError::Unavailable));
    };
    match parse_spend(result) {
        Ok(spent) => claim_from_run(&router, *run, spent.ids),
        Err(error)
            if run.amount <= MAX_CHUNK
                && run.lease_retries < MAX_AUTO_LEASE_RETRIES
                && has_free_capacity(&error) =>
        {
            run.lease_retries = run.lease_retries.saturating_add(1);
            auto_lease(&router, run);
        }
        Err(error) => handle_spend_refusal(&router, run, error),
    }
}

fn handle_spend_refusal(router: &Arc<Router>, run: Box<GovernedRun>, error: ServiceError) {
    let GovernedRun {
        router: weak_router,
        cache,
        request,
        governed,
        blocking,
        arrival_epoch,
        credit_epoch,
        reply,
        ..
    } = *run;
    let scope = governed.scope.clone();
    let shard_id = governed.shard_id;
    let explicit = request.governance.given.then_some(governed);
    let task = ParkedGoverned {
        router: weak_router,
        cache,
        request,
        governed: explicit,
        blocking,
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
        reply,
        ..
    } = run;
    let park_ctx = (blocking != Blocking::No).then_some(EmptyPark {
        cache,
        blocking,
        arrival_epoch,
    });
    claim_with_credits(router, request, governed, ids, park_ctx, reply);
}
