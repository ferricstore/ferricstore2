//! Credit-based push delivery for Flow workers (`0x025D`–`0x0260`, ADR-037).
//!
//! Each subscription holds an atomic credit balance, reserves `min(credits, max_batch)`
//! before each `claim_due_packed` (`block_ms = Some(0)`), refunds any unclaimed remainder,
//! and emits pushed batches from the durable callback (ADR-011, ADR-017).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU8, AtomicUsize};
use std::sync::{Arc, Mutex, PoisonError, Weak};

use tokio::sync::mpsc::UnboundedSender;
use wf_application::authorization::{Session, keys};
use wf_application::commands::flow::NodeService;
use wf_application::commands::queue::{Cancellation, ClaimFlows};

use crate::frame::Header;
use crate::request::{self, ClaimShape, PushCredit, PushSubscribe, PushUnsubscribe};
use crate::response;

mod turn;

use turn::{STATE_IDLE, add_credits, pump};

use super::budget::ConnBudget;
use super::connection::{Outgoing, ReplyTo};
use super::dispatch::{Context, refuse};
use super::{generic, translate};

/// Unsolicited `FLOW.PUSH.BATCH` opcode pushed on lane 0, `request_id = 0`.
pub(super) const PUSH_BATCH_OPCODE: u16 = 0x0260;
const MAX_SUBSCRIPTIONS_PER_CONN: usize = 64;
const MAX_PUSH_CREDITS: usize = 100_000;
const MAX_PUSH_BATCH: usize = 10_000;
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
    /// The most Flows one claim asks for: `max_batch`, less while a running
    /// limit refuses claims for more than it has free (ADR-037).
    asked: AtomicUsize,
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

/// Handles `FLOW.PUSH.SUBSCRIBE` (`0x025D`).
pub(super) fn subscribe(context: &Context, header: &Header, body: &[u8], reply: ReplyTo) {
    if let Err(refusal) = context.check("FLOW.CLAIM_DUE") {
        return generic::failed(reply, &refusal);
    }
    let Some(registry) = context.subscriptions.as_ref() else {
        return refuse(reply, "ERR push subscriptions unavailable");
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
    let Some(max_batch) = usize::try_from(max_batch)
        .ok()
        .filter(|n| (1..=MAX_PUSH_BATCH).contains(n))
    else {
        return refuse(reply, "ERR flow push max_batch must be between 1 and 10000");
    };
    let Some(initial_credits) = usize::try_from(initial_credits)
        .ok()
        .filter(|n| *n <= MAX_PUSH_CREDITS)
    else {
        return refuse(reply, "ERR flow push initial_credits exceeds 100000");
    };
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
            return refuse(reply, "ERR too many active push subscriptions");
        }
        registry.budget.add_subscription();
        let sub = Arc::new(Subscription {
            id: subscription_id,
            base_claim,
            shape,
            max_batch,
            asked: AtomicUsize::new(max_batch),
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
