//! Credit-exhausted parking, single-probe companion timer registration, and
//! no-barge fast queueing for governed claims.

use std::sync::Arc;
use std::time::Instant;

use wf_application::commands::queue::{Cancellation, ClaimFlows};

use crate::supervision::waiters::{Parked, Wake, Woken};

use super::super::super::router::Router;
use super::super::waiters::{CreditGate, ParkIfQueued, ParkOutcome, backup_delay_for};
use super::super::{Cache, ClaimReply, Governed};
use super::state::{Blocking, has_holder_shards, is_cancelled};
use super::{ParkedGoverned, leave};

fn attach_companion_entry(
    router: &Arc<Router>,
    scope: Vec<u8>,
    shard_id: u64,
    (id, arm_timer): (u64, bool),
    gate: &Arc<CreditGate>,
    cancellation: Option<Cancellation>,
) {
    if !gate.is_live() {
        return;
    }
    let due = if arm_timer {
        Instant::now().checked_add(backup_delay_for(id))
    } else {
        None
    };
    let weak_router = Arc::downgrade(router);
    let backup_gate = Arc::clone(gate);
    let parked = Parked::for_timer(
        due,
        cancellation,
        Box::new(move |wake| {
            let Some(mut task) = backup_gate.take() else {
                return;
            };
            if let Some(router) = weak_router.upgrade() {
                if matches!(wake, Wake::Retry | Wake::Arrived(_)) {
                    let probe = router
                        .running
                        .credit_waiters
                        .begin_head_probe(&router, &scope, shard_id, id);
                    task.orig_id = Some(id);
                    task.probe_guard = probe;
                    return task.resume(&Wake::Retry);
                }
                router.running.credit_waiters.remove_and_promote(
                    Some(&router.waiters),
                    &scope,
                    shard_id,
                    id,
                );
            }
            task.resume(&wake);
        }),
    );
    let tag = router.waiters.park_removable(parked);
    gate.attach_backup(tag, &router.waiters);
}

/// Takes what a claim that now waits for a credit was `woken` for when claims
/// that need none of its limit may wait too, moving the token out of the
/// parked task so it is passed on once and never duplicated later.
fn take_for_others(router: &Router, woken: &mut Option<Woken>) -> Option<Woken> {
    woken.take_if(|woken| router.waiters.mixed(woken))
}

/// Attempts to append a fresh single-slot blocking claim directly behind
/// existing waiters on `(scope, shard_id)` without barging ahead.
pub(in super::super) fn try_park_if_queued(
    router: &Arc<Router>,
    (request, governed): (ClaimFlows, Governed),
    cache: &Cache,
    (blocking, mut woken): (Blocking, Option<Woken>),
    reply: ClaimReply,
) -> Option<(ClaimFlows, Governed, ClaimReply, Option<Woken>)> {
    if !has_holder_shards(router, &request) {
        return Some((request, governed, reply, woken));
    }
    let scope = governed.scope.clone();
    let shard_id = governed.shard_id;
    let cancellation = request.cancellation.clone();
    let mut task = ParkedGoverned::new(
        Arc::downgrade(router),
        Arc::clone(cache),
        request,
        Some(governed),
        blocking,
        reply,
    );
    let others = take_for_others(router, &mut woken);
    task.woken = woken;
    match router
        .running
        .credit_waiters
        .park_if_queued(&scope, shard_id, cancellation.clone(), task)
    {
        ParkIfQueued::NotQueued(task) => {
            let ParkedGoverned {
                request,
                governed: Some(governed),
                reply,
                woken,
                ..
            } = *task
            else {
                return None;
            };
            Some((request, governed, reply, woken.or(others)))
        }
        ParkIfQueued::Parked {
            id,
            gate,
            arm_timer,
        } => {
            attach_companion_entry(
                router,
                scope,
                shard_id,
                (id, arm_timer),
                &gate,
                cancellation,
            );
            leave(router, others.as_ref());
            None
        }
    }
}

/// Parks an indefinite single-slot credit-exhausted claim (`block_ms == Some(0)`,
/// `limit == 1`) on `CreditWaiters` and registers a companion entry in
/// [`Router::waiters`] (with a backup timer only when this waiter is head).
pub(super) fn park_exhausted(
    router: &Arc<Router>,
    mut task: ParkedGoverned,
    scope: Vec<u8>,
    shard_id: u64,
    credit_epoch: Option<(u64, u64)>,
) {
    if let Err(error) = router.serving() {
        return task.reply.fail(error);
    }
    if is_cancelled(&task.request) {
        return task.end_unseen(router);
    }
    let cancellation = task.request.cancellation.clone();
    let others = take_for_others(router, &mut task.woken);
    let (id, gate, arm_timer) = match router.running.credit_waiters.park_with_id(
        &scope,
        shard_id,
        credit_epoch,
        cancellation.clone(),
        task,
    ) {
        ParkOutcome::RetryNow(mut task) => {
            task.woken = task.woken.or(others);
            return (*task).resume_with(&Wake::Retry, true);
        }
        ParkOutcome::Parked {
            id,
            gate,
            arm_timer,
        } => (id, gate, arm_timer),
    };
    attach_companion_entry(
        router,
        scope,
        shard_id,
        (id, arm_timer),
        &gate,
        cancellation,
    );
    leave(router, others.as_ref());
}
