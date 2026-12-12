//! Governed claim parking and wakeup coordination (ADR-014 step 15, ADR-037):
//!
//! - **Empty governed queue:** parks blocking claims (`block_ms.is_some()`) on
//!   [`Router::waiters`] while holding zero credits.
//! - **Exhausted single-slot indefinite claim (`block_ms == Some(0)`,
//!   `limit == 1`):** parks on [`super::waiters::CreditWaiters`] for instant
//!   wakeup on durable `Op::Release`, paired with a 120 ms companion backup
//!   timer in [`Router::waiters`] via one shared single-fire gate.

use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use wf_application::commands::queue::{
    Cancellation, ClaimFlows, ClaimedFlow, Partition, Reply, ServiceError,
};

use crate::supervision::waiters::{Parked, Waiters, Wake};

use super::super::claim;
use super::super::router::Router;
use super::empty::{self, EmptyOutcome};
use super::waiters::ParkOutcome;
use super::{Cache, Governed, claim_run, running, wall_ms};

/// Backup retry delay for credit-exhausted claims (covers lease-TTL expiry,
/// cross-shard reclaim, and external `FLOW.LIMIT.RELEASE` commands). Unit
/// tests use 2 s so only a durable release can wake a parked claim in time,
/// even on a loaded machine.
#[cfg(not(test))]
const CREDIT_BACKUP_DELAY: Duration = Duration::from_millis(120);
#[cfg(test)]
const CREDIT_BACKUP_DELAY: Duration = Duration::from_secs(2);

/// Two bucket-disjoint sentinel `flow_type` keys for companion backup timers in
/// [`Router::waiters`] so creates on the governed queue itself never collide
/// with its credit-wait backup timer's epoch bucket.
const CREDIT_WAIT_KEY_A: &[u8] = b"\0wf:credit-wait:0";
const CREDIT_WAIT_KEY_B: &[u8] = b"\0wf:credit-wait:1";

/// Blocking mode of a governed claim, preserving the original deadline across
/// wakeup retries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Blocking {
    No,
    Until(Instant),
    Forever,
}

impl Blocking {
    pub(super) fn from_block_ms(block_ms: Option<u64>) -> Self {
        match block_ms {
            None => Self::No,
            Some(0) => Self::Forever,
            Some(ms) => Instant::now()
                .checked_add(Duration::from_millis(ms))
                .map_or(Self::Forever, Self::Until),
        }
    }

    pub(super) fn deadline(self) -> Option<Instant> {
        match self {
            Self::Until(deadline) => Some(deadline),
            Self::No | Self::Forever => None,
        }
    }

    pub(super) fn is_expired(self, now: Instant) -> bool {
        matches!(self, Self::Until(deadline) if deadline <= now)
    }
}

/// Context carried across [`super::claim_with_credits`] so a blocking claim
/// that finds zero Flows parks on [`Router::waiters`] after releasing all
/// unused credits.
pub(super) struct EmptyPark {
    pub(super) cache: Cache,
    pub(super) blocking: Blocking,
    pub(super) arrival_epoch: u64,
}

/// Captured state of a parked governed claim, resumed at most once.
pub(super) struct ParkedGoverned {
    pub(super) router: Weak<Router>,
    pub(super) cache: Cache,
    pub(super) request: ClaimFlows,
    pub(super) governed: Option<Governed>,
    pub(super) blocking: Blocking,
    pub(super) reply: Reply<Vec<ClaimedFlow>>,
}

impl ParkedGoverned {
    pub(super) fn resume(self, wake: Wake) {
        self.resume_with(wake, false);
    }

    pub(super) fn resume_with(self, wake: Wake, credit_retried: bool) {
        let Self {
            router,
            cache,
            mut request,
            governed,
            blocking,
            reply,
        } = self;
        match wake {
            Wake::Retry => {
                let Some(router) = router.upgrade() else {
                    return reply(Err(ServiceError::Unavailable));
                };
                if let Err(error) = router.serving() {
                    return reply(Err(error));
                }
                if blocking.is_expired(Instant::now()) || is_cancelled(&request) {
                    return reply(Ok(Vec::new()));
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
                        (blocking, credit_retried),
                        wall_ms(),
                        reply,
                    );
                } else {
                    request.block_ms = remaining_block_ms(blocking);
                    claim::start(&router, request, None, reply);
                }
            }
            Wake::Expired | Wake::Cancelled => reply(Ok(Vec::new())),
            Wake::Stopped => reply(Err(ServiceError::Unavailable)),
            Wake::Full => reply(Err(ServiceError::TooManyWaiting)),
        }
    }
}

fn remaining_block_ms(blocking: Blocking) -> Option<u64> {
    match blocking {
        Blocking::No => None,
        Blocking::Forever => Some(0),
        Blocking::Until(deadline) => {
            let left = deadline.saturating_duration_since(Instant::now());
            let ms = u64::try_from(left.as_millis()).unwrap_or(u64::MAX);
            Some(ms.max(1))
        }
    }
}

pub(super) fn is_cancelled(request: &ClaimFlows) -> bool {
    request
        .cancellation
        .as_ref()
        .is_some_and(Cancellation::is_cancelled)
}

pub(super) fn is_credit_exhausted(error: &ServiceError) -> bool {
    matches!(
        error,
        ServiceError::Governance(denial) if denial.code() == b"GOVERNANCE_LIMIT_EXCEEDED"
    )
}

fn credit_wait_key(flow_type: &[u8]) -> &'static [u8] {
    if Waiters::bucket_for(flow_type) == Waiters::bucket_for(CREDIT_WAIT_KEY_A) {
        CREDIT_WAIT_KEY_B
    } else {
        CREDIT_WAIT_KEY_A
    }
}

/// Parks a blocking governed claim whose queue is currently empty directly on
/// [`Router::waiters`] while holding zero credits.
pub(super) fn park_empty(
    router: &Arc<Router>,
    task: ParkedGoverned,
    arrival_epoch: u64,
    wait_ms: Option<u64>,
) {
    if let Err(error) = router.serving() {
        return (task.reply)(Err(error));
    }
    let now = Instant::now();
    if task.blocking.is_expired(now) || is_cancelled(&task.request) {
        return (task.reply)(Ok(Vec::new()));
    }
    let deadline = task.blocking.deadline();
    let due = wait_ms.and_then(|ms| now.checked_add(Duration::from_millis(ms)));
    let partitions: Option<Arc<[Partition]>> = task
        .request
        .partitions
        .as_ref()
        .map(|names| names.iter().map(|name| Partition::parse(name)).collect());
    let request_ref = task.request.clone();
    let parked = Parked::for_claim(
        &request_ref,
        partitions,
        arrival_epoch,
        (deadline, due),
        Box::new(move |wake| task.resume(wake)),
    );
    router.waiters.park(parked);
}

/// Parks an indefinite single-slot credit-exhausted claim (`block_ms == Some(0)`,
/// `limit == 1`) on `CreditWaiters` and registers a 120 ms companion backup
/// timer in [`Router::waiters`] through one shared single-fire gate.
pub(super) fn park_exhausted(
    router: &Arc<Router>,
    task: ParkedGoverned,
    scope: Vec<u8>,
    shard_id: u64,
    credit_epoch: Option<(u64, u64)>,
) {
    if let Err(error) = router.serving() {
        return (task.reply)(Err(error));
    }
    if is_cancelled(&task.request) {
        return (task.reply)(Ok(Vec::new()));
    }
    let flow_type = task.request.flow_type.clone();
    let cancellation = task.request.cancellation.clone();
    let base_request = task.request.clone();
    let (id, gate) =
        match router
            .running
            .credit_waiters
            .park(&scope, shard_id, credit_epoch, cancellation, task)
        {
            ParkOutcome::RetryNow(task) => return (*task).resume_with(Wake::Retry, true),
            ParkOutcome::Parked { id, gate } => (id, gate),
        };
    if !gate.is_live() {
        return;
    }
    let key = credit_wait_key(&flow_type);
    let epoch = router.waiters.epoch_for(key);
    let due = Instant::now().checked_add(CREDIT_BACKUP_DELAY);
    let weak_router = Arc::downgrade(router);
    let mut parked = Parked::for_claim(
        &base_request,
        Some(Arc::from([])),
        epoch,
        (None, due),
        Box::new(move |wake| {
            let Some(task) = gate.take() else {
                return;
            };
            if let Some(router) = weak_router.upgrade() {
                router.running.credit_waiters.remove(&scope, shard_id, id);
            }
            task.resume(wake);
        }),
    );
    parked.flow_type = key.to_vec();
    parked.states.clear();
    parked.priority = None;
    parked.custom_clock = false;
    parked.running_only = false;
    router.waiters.park(parked);
}

/// Checks whether a blocking governed claim that claimed zero Flows has any
/// future-scheduled Flows to wake for, then parks it on [`Router::waiters`].
pub(super) fn park_after_empty_claim(
    router: &Arc<Router>,
    task: ParkedGoverned,
    arrival_epoch: u64,
) {
    let weak_router = Arc::downgrade(router);
    let request_ref = task.request.clone();
    empty::check(
        router,
        &request_ref,
        ServiceError::Unavailable,
        Box::new(move |outcome| {
            let Some(router) = weak_router.upgrade() else {
                return (task.reply)(Err(ServiceError::Unavailable));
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
    task: ParkedGoverned,
    (scope, shard_id): (Vec<u8>, u64),
    (arrival_epoch, credit_epoch): (u64, Option<(u64, u64)>),
    error: ServiceError,
) {
    let blocking = task.blocking;
    if blocking == Blocking::No {
        let request = task.request;
        let reply = task.reply;
        return empty::check(
            router,
            &request,
            error,
            Box::new(move |outcome| match outcome {
                EmptyOutcome::Empty { .. } => reply(Ok(Vec::new())),
                EmptyOutcome::NonEmpty(error) => reply(Err(error)),
            }),
        );
    }
    // Indefinite single-slot claims hit credit exhaustion only while work is
    // actively running: use the O(1) per-type shard summary to skip a full
    // multi-shard Peek storm when holder shards are non-empty.
    if blocking == Blocking::Forever && task.request.limit == 1 && is_credit_exhausted(&error) {
        let partitions: Option<Vec<Partition>> = task
            .request
            .partitions
            .as_ref()
            .map(|names| names.iter().map(|name| Partition::parse(name)).collect());
        if router
            .holders(&task.request, partitions.as_deref())
            .is_empty()
        {
            return park_empty(router, task, arrival_epoch, None);
        }
        return park_exhausted(router, task, scope, shard_id, credit_epoch);
    }
    let weak_router = task.router.clone();
    let request_ref = task.request.clone();
    empty::check(
        router,
        &request_ref,
        error,
        Box::new(move |outcome| {
            let Some(router) = weak_router.upgrade() else {
                return (task.reply)(Err(ServiceError::Unavailable));
            };
            match outcome {
                EmptyOutcome::Empty { wait_ms } => {
                    park_empty(&router, task, arrival_epoch, wait_ms);
                }
                EmptyOutcome::NonEmpty(error) => (task.reply)(Err(error)),
            }
        }),
    );
}

#[cfg(test)]
mod tests {
    use crate::supervision::waiters::Waiters;

    use super::{CREDIT_WAIT_KEY_A, CREDIT_WAIT_KEY_B, credit_wait_key};

    #[test]
    fn sentinel_keys_never_collide_with_any_flow_type_bucket() {
        assert_ne!(
            Waiters::bucket_for(CREDIT_WAIT_KEY_A),
            Waiters::bucket_for(CREDIT_WAIT_KEY_B)
        );
        for name in [
            b"jobs".as_slice(),
            b"orders",
            CREDIT_WAIT_KEY_A,
            CREDIT_WAIT_KEY_B,
        ] {
            assert_ne!(
                Waiters::bucket_for(name),
                Waiters::bucket_for(credit_wait_key(name))
            );
        }
    }
}
