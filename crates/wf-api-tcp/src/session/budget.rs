//! What connections may hold, as Elixir's native listener bounds it: each
//! connection's and the node's request bytes in flight, and their reply
//! bytes waiting to be written. Request bytes past a limit hold a reader
//! back (ADR-017); reply bytes past one close the connection, as Elixir's
//! `native_max_outbound_bytes_per_connection` and
//! `native_max_global_outbound_bytes` do.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use tokio::sync::watch;

use super::{Connections, InFlight};

mod node;
mod permits;
mod pool;
#[cfg(test)]
mod tests;

pub(super) use node::Node;
pub(super) use permits::{Held, Permits};
use pool::{AtomicPermitPool, put_local_u64, put_local_usize, take_local_usize};

/// I/O-task-owned inbound limits and local reserve cache isolated on its own
/// 64-byte cache line so shard-thread outbound charges never false-share it.
#[repr(align(64))]
struct InboundBudget {
    requests: AtomicPermitPool,
    bytes: AtomicPermitPool,
    local_inbound: AtomicUsize,
    inbound_chunk: usize,
    max_requests: usize,
    max_bytes: u32,
}

/// Cross-thread outbound accounting written on shard threads (`Permits::charge`)
/// and drained on the I/O task (`release_batch`), isolated on its own cache line.
#[repr(align(64))]
struct OutboundBudget {
    queued: AtomicU64,
    local_outbound: AtomicU64,
    outbound_chunk: u64,
    max_outbound: u64,
}

/// Unified per-connection inbound limits, outbound byte accounting, closing
/// flag, and max response size behind a single `Arc`.
pub(super) struct ConnBudget {
    inbound: InboundBudget,
    outbound: OutboundBudget,
    node: Arc<Node>,
    active_subscriptions: AtomicUsize,
    max_response: u32,
    closing_flag: AtomicBool,
    closing: watch::Sender<bool>,
}

impl Drop for ConnBudget {
    fn drop(&mut self) {
        self.flush_local_inbound();
        self.flush_local_outbound();
    }
}

impl ConnBudget {
    pub(super) fn new(in_flight: InFlight, guards: Connections, node: Arc<Node>) -> Arc<Self> {
        let max_requests = usize::try_from(in_flight.requests.max(1)).unwrap_or(1);
        let max_bytes = in_flight.bytes.max(1);
        let inbound_chunk = node
            .inbound
            .chunk
            .min(usize::try_from(max_bytes).unwrap_or(usize::MAX));
        let outbound_chunk = node.outbound.chunk.min(guards.max_outbound_bytes);
        Arc::new(Self {
            inbound: InboundBudget {
                requests: AtomicPermitPool::new(max_requests),
                bytes: AtomicPermitPool::new(usize::try_from(max_bytes).unwrap_or(usize::MAX)),
                local_inbound: AtomicUsize::new(0),
                inbound_chunk,
                max_requests,
                max_bytes,
            },
            outbound: OutboundBudget {
                queued: AtomicU64::new(0),
                local_outbound: AtomicU64::new(0),
                outbound_chunk,
                max_outbound: guards.max_outbound_bytes,
            },
            node,
            active_subscriptions: AtomicUsize::new(0),
            max_response: guards.max_response_bytes,
            closing_flag: AtomicBool::new(false),
            closing: watch::Sender::new(false),
        })
    }

    /// Maximum reply body bytes accepted on this connection.
    pub(super) const fn max_response(&self) -> u32 {
        self.max_response
    }

    /// Whether no request is in flight and no push subscription is active.
    pub(super) fn idle(&self) -> bool {
        self.inbound.requests.available() == self.inbound.max_requests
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
        self.closing_flag.load(Ordering::Acquire)
    }

    /// Whether this connection currently holds cached node-level inbound or
    /// outbound byte reserves.
    pub(super) fn has_local_reserves(&self) -> bool {
        self.inbound.local_inbound.load(Ordering::Relaxed) > 0
            || self.outbound.local_outbound.load(Ordering::Relaxed) > 0
    }

    /// Returns cached node reserves when the connection parks idle.
    pub(super) fn release_idle_reserves(&self) {
        self.flush_local_inbound();
        if self.idle() {
            self.flush_local_outbound();
        }
    }

    fn flush_local_inbound(&self) {
        let inbound = self.inbound.local_inbound.swap(0, Ordering::AcqRel);
        if inbound > 0 {
            self.node.inbound.semaphore.add_permits(inbound);
        }
    }

    fn flush_local_outbound(&self) {
        let outbound = self.outbound.local_outbound.swap(0, Ordering::AcqRel);
        if outbound > 0 {
            self.node
                .outbound
                .used
                .fetch_sub(outbound, Ordering::AcqRel);
        }
    }

    fn try_take_chunk_inbound(&self, need: usize, chunk: usize) -> bool {
        if take_local_usize(&self.inbound.local_inbound, need) {
            return true;
        }
        let Ok(ask) = u32::try_from(chunk) else {
            return false;
        };
        let Ok(permit) = self.node.inbound.semaphore.try_acquire_many(ask) else {
            return false;
        };
        permit.forget();
        let excess = chunk.saturating_sub(need);
        if excess > 0 {
            self.inbound
                .local_inbound
                .fetch_add(excess, Ordering::AcqRel);
        }
        true
    }

    fn try_take_node_inbound(&self, node_bytes: u32) -> bool {
        let need = usize::try_from(node_bytes).unwrap_or(usize::MAX);
        let chunk = self.inbound.inbound_chunk;
        if chunk > 0 && need <= chunk {
            if self.try_take_chunk_inbound(need, chunk) {
                return true;
            }
            self.flush_local_inbound();
        }
        if let Ok(permit) = self.node.inbound.semaphore.try_acquire_many(node_bytes) {
            permit.forget();
            return true;
        }
        false
    }

    fn try_charge_chunk_outbound(&self, bytes: u64, chunk: u64) -> bool {
        if self
            .outbound
            .local_outbound
            .try_update(Ordering::AcqRel, Ordering::Acquire, |avail| {
                avail.checked_sub(bytes)
            })
            .is_ok()
        {
            return true;
        }
        let used = self
            .node
            .outbound
            .used
            .fetch_add(chunk, Ordering::AcqRel)
            .saturating_add(chunk);
        if used <= self.node.outbound.max {
            let excess = chunk.saturating_sub(bytes);
            if excess > 0 {
                self.outbound
                    .local_outbound
                    .fetch_add(excess, Ordering::AcqRel);
            }
            return true;
        }
        self.node.outbound.used.fetch_sub(chunk, Ordering::AcqRel);
        false
    }

    pub(super) fn charge_node_outbound(&self, bytes: u64) -> bool {
        if bytes == 0 {
            return true;
        }
        let chunk = self.outbound.outbound_chunk;
        if chunk > 0 && bytes <= chunk && self.try_charge_chunk_outbound(bytes, chunk) {
            return true;
        }
        if chunk > 0 {
            self.flush_local_outbound();
        }
        let used = self
            .node
            .outbound
            .used
            .fetch_add(bytes, Ordering::AcqRel)
            .saturating_add(bytes);
        if used > self.node.outbound.max {
            self.node.outbound.used.fetch_sub(bytes, Ordering::AcqRel);
            return false;
        }
        true
    }

    fn release_node_inbound(&self, node_bytes: usize) {
        let cap = self.inbound.inbound_chunk;
        if cap == 0 || self.is_closing() {
            self.node.inbound.semaphore.add_permits(node_bytes);
            return;
        }
        let overflow = put_local_usize(&self.inbound.local_inbound, node_bytes, cap);
        if overflow > 0 {
            self.node.inbound.semaphore.add_permits(overflow);
        }
        if self.is_closing() {
            self.flush_local_inbound();
        }
    }

    fn release_node_outbound(&self, outbound_bytes: u64) {
        let cap = self.outbound.outbound_chunk;
        if cap == 0 || self.is_closing() {
            self.node
                .outbound
                .used
                .fetch_sub(outbound_bytes, Ordering::AcqRel);
            return;
        }
        let overflow = put_local_u64(&self.outbound.local_outbound, outbound_bytes, cap);
        if overflow > 0 {
            self.node
                .outbound
                .used
                .fetch_sub(overflow, Ordering::AcqRel);
        }
        if self.is_closing() {
            self.flush_local_outbound();
        }
    }

    /// Charges `outbound_bytes` for an unsolicited server-pushed frame
    /// (ADR-017, ADR-037), closing the connection if limits are exceeded.
    pub(super) fn charge_outbound(self: &Arc<Self>, outbound_bytes: u64) -> Option<Held> {
        let mine = self
            .outbound
            .queued
            .fetch_add(outbound_bytes, Ordering::AcqRel)
            .saturating_add(outbound_bytes);
        if mine > self.outbound.max_outbound || !self.charge_node_outbound(outbound_bytes) {
            self.outbound
                .queued
                .fetch_sub(outbound_bytes, Ordering::AcqRel);
            self.close();
            return None;
        }
        Some(Held {
            budget: Arc::clone(self),
            requests: 0,
            conn_bytes: 0,
            node_bytes: 0,
            outbound_bytes,
        })
    }

    /// Sets the connection closing: its reader and writer stop, and any cached
    /// node reserves are immediately returned.
    pub(super) fn close(&self) {
        self.closing_flag.store(true, Ordering::Release);
        self.closing.send_replace(true);
        self.flush_local_inbound();
        self.flush_local_outbound();
    }

    /// Wakes once the connection is set closing.
    pub(super) fn closing(&self) -> watch::Receiver<bool> {
        self.closing.subscribe()
    }

    /// Synchronous fast path when all three pools have permits available.
    pub(super) fn try_admit(self: &Arc<Self>, length: usize) -> Option<Permits> {
        let length = u32::try_from(length).unwrap_or(u32::MAX);
        let conn_bytes = length.clamp(1, self.inbound.max_bytes);
        let node_bytes = length.clamp(1, self.node.inbound.max);
        let conn_need = usize::try_from(conn_bytes).unwrap_or(usize::MAX);
        let request = self.inbound.requests.try_acquire(1)?;
        let bytes = self.inbound.bytes.try_acquire(conn_need)?;
        if !self.try_take_node_inbound(node_bytes) {
            return None;
        }
        request.forget();
        bytes.forget();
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
        let conn_bytes = length.clamp(1, self.inbound.max_bytes);
        let node_bytes = length.clamp(1, self.node.inbound.max);
        let conn_need = usize::try_from(conn_bytes).unwrap_or(usize::MAX);
        let request = self.inbound.requests.acquire(1).await;
        let bytes = self.inbound.bytes.acquire(conn_need).await;
        if !self.try_take_node_inbound(node_bytes) {
            self.flush_local_inbound();
            let node = self
                .node
                .inbound
                .semaphore
                .acquire_many(node_bytes)
                .await
                .ok()?;
            node.forget();
        }
        request.forget();
        bytes.forget();
        Some(Permits {
            budget: Some(Arc::clone(self)),
            conn_bytes,
            node_bytes,
        })
    }

    /// Releases accumulated inbound permits and outbound bytes for a whole
    /// write batch in a single lock-free update per pool.
    pub(super) fn release_batch(
        &self,
        requests: usize,
        conn_bytes: usize,
        node_bytes: usize,
        outbound_bytes: u64,
    ) {
        if outbound_bytes > 0 {
            self.outbound
                .queued
                .fetch_sub(outbound_bytes, Ordering::AcqRel);
            self.release_node_outbound(outbound_bytes);
        }
        if node_bytes > 0 {
            self.release_node_inbound(node_bytes);
        }
        if conn_bytes > 0 {
            self.inbound.bytes.release(conn_bytes);
        }
        if requests > 0 {
            self.inbound.requests.release(requests);
        }
    }
}
