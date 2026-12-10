//! What connections may hold, as Elixir's native listener bounds it: each
//! connection's and the node's request bytes in flight, and their reply
//! bytes waiting to be written. Request bytes past a limit hold a reader
//! back (ADR-017); reply bytes past one close the connection, as Elixir's
//! `native_max_outbound_bytes_per_connection` and
//! `native_max_global_outbound_bytes` do.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use tokio::sync::{Semaphore, watch};

use super::{Connections, InFlight};

/// What every connection shares: the request bytes they hold, as permits,
/// and the reply bytes they have waiting.
pub(super) struct Node {
    pub(super) inbound: Semaphore,
    pub(super) max_inbound: u32,
    outbound: AtomicU64,
    max_outbound: u64,
}

impl Node {
    pub(super) fn new(limits: &Connections) -> Arc<Self> {
        let max_inbound = limits.node_inbound_bytes.max(1);
        Arc::new(Self {
            inbound: Semaphore::new(usize::try_from(max_inbound).unwrap_or(usize::MAX)),
            max_inbound,
            outbound: AtomicU64::new(0),
            max_outbound: limits.node_outbound_bytes,
        })
    }
}

/// Unified per-connection inbound limits, outbound byte accounting, closing
/// flag, and max response size behind a single `Arc`.
pub(super) struct ConnBudget {
    requests: Semaphore,
    max_requests: usize,
    bytes: Semaphore,
    max_bytes: u32,
    node: Arc<Node>,
    queued: AtomicU64,
    active_subscriptions: AtomicUsize,
    max_outbound: u64,
    max_response: u32,
    closing: watch::Sender<bool>,
}

impl ConnBudget {
    pub(super) fn new(in_flight: InFlight, guards: Connections, node: Arc<Node>) -> Arc<Self> {
        let max_requests = usize::try_from(in_flight.requests.max(1)).unwrap_or(1);
        let max_bytes = in_flight.bytes.max(1);
        Arc::new(Self {
            requests: Semaphore::new(max_requests),
            max_requests,
            bytes: Semaphore::new(usize::try_from(max_bytes).unwrap_or(usize::MAX)),
            max_bytes,
            node,
            queued: AtomicU64::new(0),
            active_subscriptions: AtomicUsize::new(0),
            max_outbound: guards.max_outbound_bytes,
            max_response: guards.max_response_bytes,
            closing: watch::Sender::new(false),
        })
    }

    /// Maximum reply body bytes accepted on this connection.
    pub(super) const fn max_response(&self) -> u32 {
        self.max_response
    }

    /// Whether no request is in flight and no push subscription is active.
    pub(super) fn idle(&self) -> bool {
        self.requests.available_permits() == self.max_requests
            && self.active_subscriptions.load(Ordering::Acquire) == 0
    }

    /// Marks one active push subscription on this connection.
    pub(super) fn add_subscription(&self) {
        self.active_subscriptions.fetch_add(1, Ordering::AcqRel);
    }

    /// Clears one active push subscription on this connection.
    pub(super) fn remove_subscription(&self) {
        self.active_subscriptions.fetch_sub(1, Ordering::AcqRel);
    }

    /// Whether the connection is already marked closing.
    pub(super) fn is_closing(&self) -> bool {
        *self.closing.borrow()
    }

    /// Charges `outbound_bytes` for an unsolicited server-pushed frame
    /// (ADR-017, ADR-037), closing the connection if limits are exceeded.
    pub(super) fn charge_outbound(self: &Arc<Self>, outbound_bytes: u64) -> Option<Held> {
        let mine = self
            .queued
            .fetch_add(outbound_bytes, Ordering::AcqRel)
            .saturating_add(outbound_bytes);
        let node = self
            .node
            .outbound
            .fetch_add(outbound_bytes, Ordering::AcqRel)
            .saturating_add(outbound_bytes);
        let held = Held {
            budget: Arc::clone(self),
            requests: 0,
            conn_bytes: 0,
            node_bytes: 0,
            outbound_bytes,
        };
        if mine > self.max_outbound || node > self.node.max_outbound {
            let closer = Arc::clone(&held.budget);
            drop(held);
            closer.close();
            return None;
        }
        Some(held)
    }

    /// Sets the connection closing: its reader and writer stop.
    pub(super) fn close(&self) {
        self.closing.send_replace(true);
    }

    /// Wakes once the connection is set closing.
    pub(super) fn closing(&self) -> watch::Receiver<bool> {
        self.closing.subscribe()
    }

    /// Synchronous fast path when all three semaphores have permits available.
    pub(super) fn try_admit(self: &Arc<Self>, length: usize) -> Option<Permits> {
        let length = u32::try_from(length).unwrap_or(u32::MAX);
        let conn_bytes = length.clamp(1, self.max_bytes);
        let node_bytes = length.clamp(1, self.node.max_inbound);
        let request = self.requests.try_acquire().ok()?;
        let bytes = self.bytes.try_acquire_many(conn_bytes).ok()?;
        let node = self.node.inbound.try_acquire_many(node_bytes).ok()?;
        request.forget();
        bytes.forget();
        node.forget();
        Some(Permits {
            budget: Some(Arc::clone(self)),
            conn_bytes,
            node_bytes,
        })
    }

    /// Waits for room for one request with a body of `length` bytes; a body
    /// over a byte limit waits for all of it.
    pub(super) async fn admit(self: &Arc<Self>, length: usize) -> Option<Permits> {
        let length = u32::try_from(length).unwrap_or(u32::MAX);
        let conn_bytes = length.clamp(1, self.max_bytes);
        let node_bytes = length.clamp(1, self.node.max_inbound);
        let request = self.requests.acquire().await.ok()?;
        let bytes = self.bytes.acquire_many(conn_bytes).await.ok()?;
        let node = self.node.inbound.acquire_many(node_bytes).await.ok()?;
        request.forget();
        bytes.forget();
        node.forget();
        Some(Permits {
            budget: Some(Arc::clone(self)),
            conn_bytes,
            node_bytes,
        })
    }

    /// Releases accumulated inbound permits and outbound bytes for a whole
    /// write batch in a single update per counter/semaphore.
    pub(super) fn release_batch(
        &self,
        requests: usize,
        conn_bytes: usize,
        node_bytes: usize,
        outbound_bytes: u64,
    ) {
        if outbound_bytes > 0 {
            self.queued.fetch_sub(outbound_bytes, Ordering::AcqRel);
            self.node
                .outbound
                .fetch_sub(outbound_bytes, Ordering::AcqRel);
        }
        if node_bytes > 0 {
            self.node.inbound.add_permits(node_bytes);
        }
        if conn_bytes > 0 {
            self.bytes.add_permits(conn_bytes);
        }
        if requests > 0 {
            self.requests.add_permits(requests);
        }
    }
}

/// A request's share of its connection's and the node's in-flight limits,
/// converted into [`Held`] once its reply is queued (or released on drop).
pub(super) struct Permits {
    budget: Option<Arc<ConnBudget>>,
    conn_bytes: u32,
    node_bytes: u32,
}

impl Permits {
    pub(super) fn max_response(&self) -> u32 {
        self.budget.as_ref().map_or(0, |b| b.max_response())
    }

    /// Charges `outbound_bytes` and moves the shared [`Arc<ConnBudget>`] into
    /// [`Held`] without cloning; returns `None` (setting the connection
    /// closing) if outbound limits are exceeded.
    pub(super) fn charge(mut self, outbound_bytes: u64) -> Option<Held> {
        let budget = self.budget.take()?;
        let mine = budget
            .queued
            .fetch_add(outbound_bytes, Ordering::AcqRel)
            .saturating_add(outbound_bytes);
        let node = budget
            .node
            .outbound
            .fetch_add(outbound_bytes, Ordering::AcqRel)
            .saturating_add(outbound_bytes);
        let max = budget.max_outbound;
        let max_node = budget.node.max_outbound;
        let held = Held {
            budget,
            requests: 1,
            conn_bytes: self.conn_bytes,
            node_bytes: self.node_bytes,
            outbound_bytes,
        };
        if mine > max || node > max_node {
            let closer = Arc::clone(&held.budget);
            drop(held);
            closer.close();
            return None;
        }
        Some(held)
    }
}

impl Drop for Permits {
    fn drop(&mut self) {
        if let Some(budget) = self.budget.take() {
            budget.release_batch(
                1,
                usize::try_from(self.conn_bytes).unwrap_or(usize::MAX),
                usize::try_from(self.node_bytes).unwrap_or(usize::MAX),
                0,
            );
        }
    }
}

/// Both inbound permits and outbound byte charge for one queued reply,
/// releasable in batch by the writer task or individually on drop.
pub(super) struct Held {
    budget: Arc<ConnBudget>,
    requests: u32,
    conn_bytes: u32,
    node_bytes: u32,
    outbound_bytes: u64,
}

impl Held {
    /// Transfers every permit and outbound byte count out for one batched
    /// [`ConnBudget::release_batch`] call; dropping this value then does
    /// nothing.
    pub(super) fn take_all(&mut self) -> (usize, usize, usize, u64) {
        let requests = usize::try_from(std::mem::take(&mut self.requests)).unwrap_or(usize::MAX);
        let conn_bytes =
            usize::try_from(std::mem::take(&mut self.conn_bytes)).unwrap_or(usize::MAX);
        let node_bytes =
            usize::try_from(std::mem::take(&mut self.node_bytes)).unwrap_or(usize::MAX);
        let outbound_bytes = std::mem::take(&mut self.outbound_bytes);
        (requests, conn_bytes, node_bytes, outbound_bytes)
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        let (requests, conn_bytes, node_bytes, outbound_bytes) = self.take_all();
        if requests > 0 || conn_bytes > 0 || node_bytes > 0 || outbound_bytes > 0 {
            self.budget
                .release_batch(requests, conn_bytes, node_bytes, outbound_bytes);
        }
    }
}
