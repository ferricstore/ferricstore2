//! One subscription's claim turns (ADR-037): at most one claim in flight,
//! credits reserved before it and refunded after, the batch pushed from the
//! durable callback, and a later turn when the node answered without
//! parking the claim.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use wf_application::authorization::Refusal;
use wf_application::commands::queue::{Cancellation, PackedClaimedFlows, ServiceError};

use crate::response;

use super::super::connection::send_push_frame;
use super::super::deadline::now_ms;
use super::{MAX_PUSH_CREDITS, PUSH_BATCH_OPCODE, Subscription};

#[cfg(test)]
mod tests;

const BUSY_BACKOFF: Duration = Duration::from_millis(50);
/// How long a subscription waits to ask again when the node answered with
/// no Flows or a spent limit: it does not park a governed claim.
const IDLE_BACKOFF: Duration = Duration::from_millis(100);
/// Deterministic jitter span added to retry backoff so retrying subscriptions
/// do not synchronize into lock-step thundering herds.
const RETRY_JITTER_MS: u64 = 50;
/// The reason a batch the connection may not send ends its subscription.
const RESPONSE_LIMIT: &str = "ERR native response byte limit exceeded";

pub(super) const STATE_IDLE: u8 = 0;
pub(super) const AUTH_GEN_UNCHECKED: u64 = u64::MAX;
const STATE_STARTING: u8 = 1;
const STATE_IN_FLIGHT: u8 = 2;
const STATE_DONE_SYNC: u8 = 3;
const STATE_STOP_SYNC: u8 = 4;

fn reserve_credits(credits: &AtomicUsize, max_batch: usize) -> usize {
    let mut reserved = 0_usize;
    let _updated = credits.try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
        if current == 0 {
            reserved = 0;
            return None;
        }
        let take = current.min(max_batch);
        reserved = take;
        Some(current.saturating_sub(take))
    });
    reserved
}

pub(super) fn add_credits(credits: &AtomicUsize, delta: usize) {
    if delta > 0 {
        let _updated = credits.try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
            Some(current.saturating_add(delta).min(MAX_PUSH_CREDITS))
        });
    }
}

fn refused(refusal: Refusal) -> ServiceError {
    match refusal {
        Refusal::NoAuth => ServiceError::NoAuth("NOAUTH Authentication required.".to_owned()),
        Refusal::NoPerm(text) => ServiceError::NoPerm(text),
    }
}

fn check_session(sub: &Subscription) -> Result<(), ServiceError> {
    let gen_before = sub.service.auth_generation();
    if let Some(generation) = gen_before
        && generation != AUTH_GEN_UNCHECKED
        && sub.checked_auth_gen.load(Ordering::Acquire) == generation
    {
        return Ok(());
    }
    let mut session = sub.session.lock().unwrap_or_else(PoisonError::into_inner);
    if !sub.service.current(&mut session) {
        sub.checked_auth_gen
            .store(AUTH_GEN_UNCHECKED, Ordering::Release);
        return Err(ServiceError::NoAuth(
            "NOAUTH session credentials changed".to_owned(),
        ));
    }
    sub.service
        .check(&session, "FLOW.CLAIM_DUE")
        .map_err(refused)?;
    sub.service
        .check_touched(&session, "FLOW.CLAIM_DUE", &sub.base_claim)
        .map_err(refused)?;
    let next_gen = match (gen_before, sub.service.auth_generation()) {
        (Some(before), Some(after))
            if before == after
                && before != AUTH_GEN_UNCHECKED
                && session.expires_at_ms().is_none() =>
        {
            before
        }
        _ => AUTH_GEN_UNCHECKED,
    };
    sub.checked_auth_gen.store(next_gen, Ordering::Release);
    Ok(())
}

impl Subscription {
    /// What cancels its claim that waits: the subscription's end, or a
    /// change of what its user may do (ADR-062), which the next turn checks.
    fn waiting(&self) -> Cancellation {
        let session = self.session.lock().unwrap_or_else(PoisonError::into_inner);
        self.cancelled.of(&session, now_ms)
    }
}

pub(super) fn terminate(sub: &Arc<Subscription>, error: &ServiceError) {
    sub.cancelled.cancel();
    if let Some(registry) = sub.registry.upgrade() {
        let _removed = registry.remove(sub.id);
    }
    if !sub.budget.is_closing() {
        let _sent = send_push_frame(&sub.outgoing, &sub.budget, PUSH_BATCH_OPCODE, 96, |out| {
            response::compact_push_terminated_into(sub.id, error, out)
        });
    }
}

pub(super) fn pump(sub: &Arc<Subscription>) {
    loop {
        if sub.cancelled.is_cancelled() || sub.budget.is_closing() {
            return;
        }
        if sub
            .state
            .compare_exchange(
                STATE_IDLE,
                STATE_STARTING,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            return;
        }
        let take = reserve_credits(&sub.credits, sub.asked.load(Ordering::Acquire));
        if take == 0 {
            sub.state.store(STATE_IDLE, Ordering::Release);
            if sub.credits.load(Ordering::Acquire) > 0 {
                continue;
            }
            return;
        }
        if let Err(error) = check_session(sub) {
            add_credits(&sub.credits, take);
            sub.state.store(STATE_IDLE, Ordering::Release);
            terminate(sub, &error);
            return;
        }
        let mut request = sub.base_claim.clone();
        request.limit = take;
        request.block_ms = Some(0);
        request.cancellation = Some(sub.waiting());
        let sub_cb = Arc::clone(sub);
        sub.service.claim_due_packed(
            request,
            Box::new(move |result| on_claimed(&sub_cb, take, result)),
        );
        // Transition STARTING -> IN_FLIGHT if async, else consume DONE_SYNC / STOP_SYNC.
        if sub
            .state
            .compare_exchange(
                STATE_STARTING,
                STATE_IN_FLIGHT,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
        {
            return;
        }
        let sync_state = sub.state.swap(STATE_IDLE, Ordering::AcqRel);
        if sync_state != STATE_DONE_SYNC {
            return;
        }
    }
}

fn finish_turn(sub: &Arc<Subscription>, should_continue: bool) {
    let sync_next = if should_continue {
        STATE_DONE_SYNC
    } else {
        STATE_STOP_SYNC
    };
    if sub
        .state
        .compare_exchange(
            STATE_STARTING,
            sync_next,
            Ordering::AcqRel,
            Ordering::Acquire,
        )
        .is_ok()
    {
        return;
    }
    sub.state.store(STATE_IDLE, Ordering::Release);
    if should_continue {
        pump(sub);
    }
}

/// Adds deterministic jitter in `[0, RETRY_JITTER_MS)` ms from the
/// subscription's id and allocation address so concurrent connections using
/// identical subscription ids do not wake in lockstep.
fn jittered_delay(sub_id: u64, salt: usize, delay: Duration) -> Duration {
    let mixed = sub_id
        .wrapping_add(u64::try_from(salt).unwrap_or(0))
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        >> 32;
    let jitter = mixed.checked_rem(RETRY_JITTER_MS).unwrap_or(0);
    delay.saturating_add(Duration::from_millis(jitter))
}

/// Ends this turn and starts the next one after jittered `delay`.
fn later(sub: &Arc<Subscription>, delay: Duration) {
    finish_turn(sub, false);
    if !sub.cancelled.is_cancelled() && !sub.budget.is_closing() {
        let retry = Arc::clone(sub);
        let wait = jittered_delay(sub.id, Arc::as_ptr(sub).addr(), delay);
        sub.runtime.spawn(async move {
            tokio::time::sleep(wait).await;
            pump(&retry);
        });
    }
}

fn on_claimed(
    sub: &Arc<Subscription>,
    reserved: usize,
    result: Result<PackedClaimedFlows, ServiceError>,
) {
    let should_continue = match result {
        Ok(flows) if flows.is_empty() => {
            // A parked claim answers with no Flows only once cancelled; a
            // governed claim, which the node does not park, whenever none
            // is due. Ask again later rather than stop.
            add_credits(&sub.credits, reserved);
            return later(sub, IDLE_BACKOFF);
        }
        Ok(flows) => {
            add_credits(&sub.credits, reserved.saturating_sub(flows.len()));
            let _grown = sub
                .asked
                .try_update(Ordering::AcqRel, Ordering::Acquire, |asked| {
                    (asked < sub.max_batch).then(|| asked.saturating_mul(2).min(sub.max_batch))
                });
            if sub.cancelled.is_cancelled() || sub.budget.is_closing() {
                false
            } else {
                let cap = flows
                    .data
                    .len()
                    .saturating_add(flows.items.len().saturating_mul(28))
                    .saturating_add(24);
                let sent =
                    send_push_frame(&sub.outgoing, &sub.budget, PUSH_BATCH_OPCODE, cap, |out| {
                        response::compact_push_batch_into(sub.id, &flows, sub.shape, out)
                    });
                if !sent && !sub.budget.is_closing() {
                    terminate(sub, &ServiceError::BadRequest(RESPONSE_LIMIT.to_owned()));
                }
                sent
            }
        }
        Err(ServiceError::Busy | ServiceError::TooManyWaiting) => {
            add_credits(&sub.credits, reserved);
            return later(sub, BUSY_BACKOFF);
        }
        Err(ServiceError::Governance(denial)) if denial.code() == b"GOVERNANCE_LIMIT_EXCEEDED" => {
            // A running limit refuses a claim for more Flows than it has
            // credits free, as Elixir does: ask for half as many at once,
            // and once one is refused, wait for its Flows to finish.
            add_credits(&sub.credits, reserved);
            let halved = sub
                .asked
                .try_update(Ordering::AcqRel, Ordering::Acquire, |asked| {
                    (asked > 1).then_some(asked / 2)
                });
            if halved.is_err() {
                return later(sub, IDLE_BACKOFF);
            }
            true
        }
        Err(error) => {
            add_credits(&sub.credits, reserved);
            if !sub.cancelled.is_cancelled() {
                terminate(sub, &error);
            }
            false
        }
    };
    finish_turn(sub, should_continue);
}
