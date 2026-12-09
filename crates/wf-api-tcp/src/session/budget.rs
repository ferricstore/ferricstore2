//! What connections may hold, as Elixir's native listener bounds it: each
//! connection's and the node's request bytes in flight, and their reply
//! bytes waiting to be written. Request bytes past a limit hold a reader
//! back (ADR-017); reply bytes past one close the connection, as Elixir's
//! `native_max_outbound_bytes_per_connection` and
//! `native_max_global_outbound_bytes` do.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

use super::{Connections, InFlight};

/// What every connection shares: the request bytes they hold, as permits,
/// and the reply bytes they have waiting.
pub(super) struct Node {
    pub(super) inbound: Arc<Semaphore>,
    pub(super) max_inbound: u32,
    outbound: AtomicU64,
    max_outbound: u64,
}

impl Node {
    pub(super) fn new(limits: &Connections) -> Arc<Self> {
        let max_inbound = limits.node_inbound_bytes.max(1);
        Arc::new(Self {
            inbound: Arc::new(Semaphore::new(
                usize::try_from(max_inbound).unwrap_or(usize::MAX),
            )),
            max_inbound,
            outbound: AtomicU64::new(0),
            max_outbound: limits.node_outbound_bytes,
        })
    }
}

/// One connection's reply bytes waiting to be written, against its own
/// limit and the node's, and whether it is closing.
pub(super) struct Outbound {
    queued: AtomicU64,
    max: u64,
    node: Arc<Node>,
    closing: watch::Sender<bool>,
}

/// Reply bytes charged to a connection and the node until the reply is
/// written or dropped.
pub(super) struct Charge {
    bytes: u64,
    outbound: Arc<Outbound>,
}

impl Charge {
    /// Transfers the charged bytes out so a writer can release a whole batch
    /// with one [`Outbound::release_batch`] call; dropping this charge then
    /// does nothing.
    pub(super) fn take_bytes(&mut self) -> u64 {
        std::mem::take(&mut self.bytes)
    }
}

impl Outbound {
    pub(super) fn new(max: u64, node: Arc<Node>) -> Arc<Self> {
        Arc::new(Self {
            queued: AtomicU64::new(0),
            max,
            node,
            closing: watch::Sender::new(false),
        })
    }

    /// Charges a reply of `bytes`, taking ownership of the [`Arc`] to avoid an
    /// extra refcount increment/decrement; `None`, with the connection set
    /// closing, when it would pass the connection's limit or the node's.
    pub(super) fn charge_owned(self: Arc<Self>, bytes: u64) -> Option<Charge> {
        let mine = self
            .queued
            .fetch_add(bytes, Ordering::AcqRel)
            .saturating_add(bytes);
        let node = self
            .node
            .outbound
            .fetch_add(bytes, Ordering::AcqRel)
            .saturating_add(bytes);
        let max = self.max;
        let max_node = self.node.max_outbound;
        let charge = Charge {
            bytes,
            outbound: self,
        };
        if mine > max || node > max_node {
            let outbound = Arc::clone(&charge.outbound);
            drop(charge);
            outbound.close();
            return None;
        }
        Some(charge)
    }

    /// Releases `bytes` accumulated from one or more [`Charge::take_bytes`]
    /// calls in a single atomic update per counter.
    pub(super) fn release_batch(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        self.queued.fetch_sub(bytes, Ordering::AcqRel);
        self.node.outbound.fetch_sub(bytes, Ordering::AcqRel);
    }

    /// Sets the connection closing: its reader and writer stop.
    pub(super) fn close(&self) {
        self.closing.send_replace(true);
    }

    /// Wakes once the connection is set closing.
    pub(super) fn closing(&self) -> watch::Receiver<bool> {
        self.closing.subscribe()
    }
}

/// A request's share of its connection's and the node's in-flight limits,
/// given back when its reply is written or dropped.
pub(super) struct Permits {
    _request: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
    _node: OwnedSemaphorePermit,
}

/// The connection's in-flight limits, and its share of the node's, as
/// permits.
pub(super) struct Limits {
    requests: Arc<Semaphore>,
    max_requests: usize,
    bytes: Arc<Semaphore>,
    max_bytes: u32,
    node: Arc<Node>,
}

impl Limits {
    pub(super) fn new(limit: InFlight, node: Arc<Node>) -> Self {
        let max_requests = usize::try_from(limit.requests.max(1)).unwrap_or(1);
        let permits =
            |count: u32| Arc::new(Semaphore::new(usize::try_from(count.max(1)).unwrap_or(1)));
        Self {
            requests: Arc::new(Semaphore::new(max_requests)),
            max_requests,
            bytes: permits(limit.bytes),
            max_bytes: limit.bytes.max(1),
            node,
        }
    }

    /// Whether no request is in flight.
    pub(super) fn idle(&self) -> bool {
        self.requests.available_permits() == self.max_requests
    }

    /// Synchronous fast path when all three semaphores have permits available.
    pub(super) fn try_admit(&self, length: usize) -> Option<Permits> {
        let length = u32::try_from(length).unwrap_or(u32::MAX);
        let request = Arc::clone(&self.requests).try_acquire_owned().ok()?;
        let bytes = Arc::clone(&self.bytes)
            .try_acquire_many_owned(length.clamp(1, self.max_bytes))
            .ok()?;
        let node = Arc::clone(&self.node.inbound)
            .try_acquire_many_owned(length.clamp(1, self.node.max_inbound))
            .ok()?;
        Some(Permits {
            _request: request,
            _bytes: bytes,
            _node: node,
        })
    }

    /// Waits for room for one request with a body of `length` bytes; a body
    /// over a byte limit waits for all of it.
    pub(super) async fn admit(&self, length: usize) -> Option<Permits> {
        let request = Arc::clone(&self.requests).acquire_owned().await.ok()?;
        let length = u32::try_from(length).unwrap_or(u32::MAX);
        let bytes = Arc::clone(&self.bytes)
            .acquire_many_owned(length.clamp(1, self.max_bytes))
            .await
            .ok()?;
        let node = Arc::clone(&self.node.inbound)
            .acquire_many_owned(length.clamp(1, self.node.max_inbound))
            .await
            .ok()?;
        Some(Permits {
            _request: request,
            _bytes: bytes,
            _node: node,
        })
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        if self.bytes == 0 {
            return;
        }
        self.outbound.queued.fetch_sub(self.bytes, Ordering::AcqRel);
        self.outbound
            .node
            .outbound
            .fetch_sub(self.bytes, Ordering::AcqRel);
    }
}
