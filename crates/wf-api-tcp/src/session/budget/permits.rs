//! Inbound permit and outbound byte guards ([`Permits`] and [`Held`]) for
//! requests and queued replies on one connection.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::ConnBudget;

/// A request's share of its connection's and the node's in-flight limits,
/// converted into [`Held`] once its reply is queued (or released on drop).
pub(in super::super) struct Permits {
    pub(super) budget: Option<Arc<ConnBudget>>,
    pub(super) conn_bytes: u32,
    pub(super) node_bytes: u32,
}

impl Permits {
    pub(in super::super) fn max_response(&self) -> u32 {
        self.budget.as_ref().map_or(0, |b| b.max_response())
    }

    /// Charges `outbound_bytes` and moves the shared [`Arc<ConnBudget>`] into
    /// [`Held`] without cloning; returns `None` (setting the connection
    /// closing) if outbound limits are exceeded.
    pub(in super::super) fn charge(mut self, outbound_bytes: u64) -> Option<Held> {
        let budget = self.budget.take()?;
        let mine = budget
            .outbound
            .queued
            .fetch_add(outbound_bytes, Ordering::AcqRel)
            .saturating_add(outbound_bytes);
        if mine > budget.outbound.max_outbound || !budget.charge_node_outbound(outbound_bytes) {
            budget
                .outbound
                .queued
                .fetch_sub(outbound_bytes, Ordering::AcqRel);
            budget.release_batch(
                1,
                usize::try_from(self.conn_bytes).unwrap_or(usize::MAX),
                usize::try_from(self.node_bytes).unwrap_or(usize::MAX),
                0,
            );
            budget.close();
            return None;
        }
        Some(Held {
            budget,
            requests: 1,
            conn_bytes: self.conn_bytes,
            node_bytes: self.node_bytes,
            outbound_bytes,
        })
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
pub(in super::super) struct Held {
    pub(super) budget: Arc<ConnBudget>,
    pub(super) requests: u32,
    pub(super) conn_bytes: u32,
    pub(super) node_bytes: u32,
    pub(super) outbound_bytes: u64,
}

impl Held {
    /// Transfers every permit and outbound byte count out for one batched
    /// [`ConnBudget::release_batch`] call; dropping this value then does
    /// nothing.
    pub(in super::super) fn take_all(&mut self) -> (usize, usize, usize, u64) {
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
