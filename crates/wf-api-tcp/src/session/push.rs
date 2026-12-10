//! Credit-based push delivery for Flow workers (`0x025D`–`0x0260`, ADR-037).
//!
//! Each active subscription on a connection holds an atomic credit balance and
//! drives at most one in-flight `claim_due_packed` (`block_ms = Some(0)`).
//! Before claiming, it reserves `min(credits, max_batch)` credits and refunds
//! any unclaimed remainder on reply, so the server never leases more jobs than
//! granted credits. Pushed batches emit only from the durable claim callback
//! (ADR-011) directly into the connection writer (ADR-017).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use tokio::sync::mpsc::UnboundedSender;
use wf_application::authorization::{KeyRules, Refusal, Session, keys};
use wf_application::commands::flow::NodeService;
use wf_application::commands::queue::{Cancellation, ClaimFlows, PackedClaimedFlows, ServiceError};

use crate::frame::Header;
use crate::request::{self, ClaimShape, PushCredit, PushSubscribe, PushUnsubscribe};
use crate::response;

use super::budget::ConnBudget;
use super::connection::{Outgoing, ReplyTo, send_push_frame};
use super::dispatch::{Context, refuse};
use super::{generic, translate};

/// Unsolicited `FLOW.PUSH.BATCH` opcode pushed on lane 0, `request_id = 0`.
pub(super) const PUSH_BATCH_OPCODE: u16 = 0x0260;
const MAX_SUBSCRIPTIONS_PER_CONN: usize = 64;
const MAX_PUSH_CREDITS: usize = 100_000;
const MAX_PUSH_BATCH: usize = 10_000;
const BUSY_BACKOFF: Duration = Duration::from_millis(50);

const STATE_IDLE: u8 = 0;
const STATE_STARTING: u8 = 1;
const STATE_IN_FLIGHT: u8 = 2;
const STATE_DONE_SYNC: u8 = 3;
const STATE_STOP_SYNC: u8 = 4;

/// Per-connection registry of active push subscriptions.
pub(super) struct Registry {
    subs: Mutex<HashMap<u64, Arc<Subscription>>>,
    outgoing: UnboundedSender<Outgoing>,
    budget: Arc<ConnBudget>,
}

impl Registry {
    pub(super) fn new(outgoing: UnboundedSender<Outgoing>, budget: Arc<ConnBudget>) -> Arc<Self> {
        Arc::new(Self {
            subs: Mutex::new(HashMap::new()),
            outgoing,
            budget,
        })
    }

    /// Cancels and removes every active subscription when the connection ends.
    pub(super) fn cancel_all(&self) {
        let removed: Vec<Arc<Subscription>> = {
            let mut map = self.subs.lock().unwrap_or_else(PoisonError::into_inner);
            map.drain().map(|(_, sub)| sub).collect()
        };
        for sub in removed {
            sub.cancelled.cancel();
        }
    }

    fn remove(&self, id: u64) -> Option<Arc<Subscription>> {
        let mut map = self.subs.lock().unwrap_or_else(PoisonError::into_inner);
        map.remove(&id)
    }
}

struct Subscription {
    id: u64,
    base_claim: ClaimFlows,
    shape: ClaimShape,
    max_batch: usize,
    credits: AtomicUsize,
    state: AtomicU8,
    cancelled: Cancellation,
    service: Arc<dyn NodeService>,
    session: Mutex<Session>,
    outgoing: UnboundedSender<Outgoing>,
    budget: Arc<ConnBudget>,
    runtime: tokio::runtime::Handle,
    registry: Weak<Registry>,
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.budget.remove_subscription();
    }
}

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

fn add_credits(credits: &AtomicUsize, delta: usize) {
    if delta == 0 {
        return;
    }
    let _updated = credits.try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
        Some(current.saturating_add(delta).min(MAX_PUSH_CREDITS))
    });
}

fn refused(refusal: Refusal) -> ServiceError {
    match refusal {
        Refusal::NoAuth => ServiceError::NoAuth("NOAUTH Authentication required.".to_owned()),
        Refusal::NoPerm(text) => ServiceError::NoPerm(text),
    }
}

fn check_session(sub: &Subscription) -> Result<(), ServiceError> {
    let mut session = sub.session.lock().unwrap_or_else(PoisonError::into_inner);
    if !sub.service.current(&mut session) {
        return Err(ServiceError::NoAuth(
            "NOAUTH session credentials changed".to_owned(),
        ));
    }
    sub.service
        .check(&session, "FLOW.CLAIM_DUE")
        .map_err(refused)?;
    match sub.service.key_rules(&session) {
        KeyRules::All => Ok(()),
        rules @ KeyRules::Patterns(_) => rules
            .check("FLOW.CLAIM_DUE", &keys::claimed(&sub.base_claim))
            .map_err(refused),
    }
}

fn terminate(sub: &Arc<Subscription>, error: &ServiceError) {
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

fn pump(sub: &Arc<Subscription>) {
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
        let take = reserve_credits(&sub.credits, sub.max_batch);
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
        request.cancellation = Some(sub.cancelled.clone());
        let sub_cb = Arc::clone(sub);
        sub.service.claim_due_packed(
            request,
            Box::new(move |result| on_claimed(&sub_cb, take, result)),
        );
        // Transition STARTING -> IN_FLIGHT if async. If the callback completed
        // synchronously, it left DONE_SYNC (continue) or STOP_SYNC (stop).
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
        .compare_exchange(STATE_STARTING, sync_next, Ordering::AcqRel, Ordering::Acquire)
        .is_ok()
    {
        return;
    }
    sub.state.store(STATE_IDLE, Ordering::Release);
    if should_continue {
        pump(sub);
    }
}

fn on_claimed(
    sub: &Arc<Subscription>,
    reserved: usize,
    result: Result<PackedClaimedFlows, ServiceError>,
) {
    let should_continue = match result {
        Ok(flows) => {
            add_credits(&sub.credits, reserved.saturating_sub(flows.len()));
            if !flows.is_empty() && !sub.cancelled.is_cancelled() && !sub.budget.is_closing() {
                let cap = flows
                    .data
                    .len()
                    .saturating_add(flows.items.len().saturating_mul(28))
                    .saturating_add(24);
                send_push_frame(&sub.outgoing, &sub.budget, PUSH_BATCH_OPCODE, cap, |out| {
                    response::compact_push_batch_into(sub.id, &flows, sub.shape, out)
                })
            } else {
                false
            }
        }
        Err(ServiceError::Busy) => {
            add_credits(&sub.credits, reserved);
            finish_turn(sub, false);
            if !sub.cancelled.is_cancelled() && !sub.budget.is_closing() {
                let retry = Arc::clone(sub);
                sub.runtime.spawn(async move {
                    tokio::time::sleep(BUSY_BACKOFF).await;
                    pump(&retry);
                });
            }
            return;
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

/// Handles `FLOW.PUSH.SUBSCRIBE` (`0x025D`).
pub(super) fn subscribe(context: &Context, header: &Header, body: &[u8], reply: ReplyTo) {
    if let Err(refusal) = context.check("FLOW.CLAIM_DUE") {
        return generic::failed(reply, &refusal);
    }
    let Some(registry) = context.subscriptions.as_ref() else {
        return refuse(reply, "ERR push subscriptions are unavailable on this connection");
    };
    let PushSubscribe {
        subscription_id,
        initial_credits,
        max_batch,
        mut claim,
    } = match request::push_subscribe(header.flags, body) {
        Ok(parsed) => parsed,
        Err(error) => return refuse(reply, error.message()),
    };
    if subscription_id == 0 {
        return refuse(reply, "ERR flow push subscription_id must be non-zero");
    }
    let Ok(max_batch) = usize::try_from(max_batch) else {
        return refuse(reply, "ERR flow push max_batch must be between 1 and 10000");
    };
    if !(1..=MAX_PUSH_BATCH).contains(&max_batch) {
        return refuse(reply, "ERR flow push max_batch must be between 1 and 10000");
    }
    let Ok(initial_credits) = usize::try_from(initial_credits) else {
        return refuse(reply, "ERR flow push initial_credits exceeds maximum 100000");
    };
    if initial_credits > MAX_PUSH_CREDITS {
        return refuse(reply, "ERR flow push initial_credits exceeds maximum 100000");
    }
    claim.limit = i64::try_from(max_batch).unwrap_or(1);
    claim.block_ms = None;
    let (base_claim, shape) = match translate::build_claim_request(context, claim) {
        Ok(built) => built,
        Err(message) => return refuse(reply, &message),
    };
    if let Err(refusal) = context.check_keys("FLOW.CLAIM_DUE", || keys::claimed(&base_claim)) {
        return generic::failed(reply, &refusal);
    }
    let runtime = tokio::runtime::Handle::current();
    let sub = {
        let mut map = registry.subs.lock().unwrap_or_else(PoisonError::into_inner);
        if map.contains_key(&subscription_id) {
            return refuse(reply, "ERR flow push subscription_id is already active");
        }
        if map.len() >= MAX_SUBSCRIPTIONS_PER_CONN {
            return refuse(reply, "ERR too many active push subscriptions on connection");
        }
        registry.budget.add_subscription();
        let sub = Arc::new(Subscription {
            id: subscription_id,
            base_claim,
            shape,
            max_batch,
            credits: AtomicUsize::new(initial_credits),
            state: AtomicU8::new(STATE_IDLE),
            cancelled: Cancellation::new(),
            service: Arc::clone(&context.service),
            session: Mutex::new(context.session.clone()),
            outgoing: registry.outgoing.clone(),
            budget: Arc::clone(&registry.budget),
            runtime,
            registry: Arc::downgrade(registry),
        });
        map.insert(subscription_id, Arc::clone(&sub));
        sub
    };
    reply.send_with_cap(0, 9, |out| response::ok_text_into(b"OK", out));
    if initial_credits > 0 {
        pump(&sub);
    }
}

/// Handles `FLOW.PUSH.CREDIT` (`0x025E`).
pub(super) fn credit(context: &Context, header: &Header, body: &[u8], reply: ReplyTo) {
    if let Err(refusal) = context.check("FLOW.CLAIM_DUE") {
        return generic::failed(reply, &refusal);
    }
    let PushCredit {
        subscription_id,
        grant_credits,
    } = match request::push_credit(header.flags, body) {
        Ok(parsed) => parsed,
        Err(error) => return refuse(reply, error.message()),
    };
    let Some(sub) = context.subscriptions.as_ref().and_then(|registry| {
        let map = registry.subs.lock().unwrap_or_else(PoisonError::into_inner);
        map.get(&subscription_id).cloned()
    }) else {
        return refuse(reply, "ERR unknown flow push subscription_id");
    };
    let delta = usize::try_from(grant_credits).unwrap_or(MAX_PUSH_CREDITS);
    add_credits(&sub.credits, delta);
    reply.send_with_cap(0, 9, |out| response::ok_text_into(b"OK", out));
    if delta > 0 {
        pump(&sub);
    }
}

/// Handles `FLOW.PUSH.UNSUBSCRIBE` (`0x025F`).
pub(super) fn unsubscribe(context: &Context, header: &Header, body: &[u8], reply: ReplyTo) {
    if let Err(refusal) = context.check("FLOW.CLAIM_DUE") {
        return generic::failed(reply, &refusal);
    }
    let PushUnsubscribe { subscription_id } = match request::push_unsubscribe(header.flags, body) {
        Ok(parsed) => parsed,
        Err(error) => return refuse(reply, error.message()),
    };
    if let Some(sub) = context
        .subscriptions
        .as_ref()
        .and_then(|registry| registry.remove(subscription_id))
    {
        sub.cancelled.cancel();
    }
    reply.send_with_cap(0, 9, |out| response::ok_text_into(b"OK", out));
}
