//! What connections may hold, as Elixir's native listener bounds it: each
//! connection's and the node's request bytes in flight, and their reply
//! bytes waiting to be written. Request bytes past a limit hold a reader
//! back (ADR-017); reply bytes past one close the connection, as Elixir's
//! `native_max_outbound_bytes_per_connection` and
//! `native_max_global_outbound_bytes` do.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::{Semaphore, watch};

use super::Connections;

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

impl Outbound {
    pub(super) fn new(max: u64, node: Arc<Node>) -> Arc<Self> {
        Arc::new(Self {
            queued: AtomicU64::new(0),
            max,
            node,
            closing: watch::Sender::new(false),
        })
    }

    /// Charges a reply of `bytes`; `None`, with the connection set
    /// closing, when it would pass the connection's limit or the node's.
    pub(super) fn charge(self: &Arc<Self>, bytes: u64) -> Option<Charge> {
        let mine = self
            .queued
            .fetch_add(bytes, Ordering::AcqRel)
            .saturating_add(bytes);
        let node = self
            .node
            .outbound
            .fetch_add(bytes, Ordering::AcqRel)
            .saturating_add(bytes);
        let charge = Charge {
            bytes,
            outbound: Arc::clone(self),
        };
        if mine > self.max || node > self.node.max_outbound {
            drop(charge);
            self.close();
            return None;
        }
        Some(charge)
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

impl Drop for Charge {
    fn drop(&mut self) {
        self.outbound.queued.fetch_sub(self.bytes, Ordering::AcqRel);
        self.outbound
            .node
            .outbound
            .fetch_sub(self.bytes, Ordering::AcqRel);
    }
}
