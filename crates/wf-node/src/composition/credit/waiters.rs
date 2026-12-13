//! Event-driven, scope-sharded strict-FIFO registry of single-slot governed
//! claims waiting for durable credit releases (`Op::Release`), embedded inside
//! [`super::running::Running`].
//!
//! ## Concurrency & Fairness
//! - Scopes shard across 16 cache-line-aligned mutex stripes so independent
//!   `flow_type`s never contend on a single global table lock.
//! - Each `(scope, shard_id)` queue maintains strict FIFO ordering via globally
//!   monotonic arrival IDs; woken waiters carry `orig_id` so a failed spend
//!   re-parks at the head instead of starving behind newcomers, and fresh
//!   `limit == 1, block_ms == Some(0)` claims queue behind existing waiters
//!   via [`CreditWaiters::park_if_queued`] instead of barging ahead.
//! - Only the queue head holds an active `Router::waiters` backup timer
//!   (single-probe); non-head waiters register timer-free cancellation entries.
//! - Sibling-shard wakeups driven by global `owner_free` drain in strict global
//!   FIFO order across shards and are bounded by an RAII `free_in_flight` guard.

mod gate;
mod ops;
mod stripe;

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use crate::supervision::waiters::Waiters;

use super::park::ParkedGoverned;
use stripe::{
    StripeTable, WakeBatch, drain_policy_change_in_stripe, drain_released_in_stripe, scope_bucket,
    scope_stripe_idx, shard_bucket,
};

pub(super) use gate::{CreditGate, FreeProbeGuard, HeadProbeGuard, backup_delay_for};

pub(super) const RELEASE_EPOCH_BUCKETS: usize = 64;
pub(super) const RELEASE_EPOCH_MASK: u64 = 63;
const WAITER_STRIPES: usize = 16;
pub(super) const WAITER_STRIPE_MASK: u64 = 15;

#[repr(align(64))]
pub(super) struct PaddedU64(pub(super) AtomicU64);

#[repr(align(64))]
pub(super) struct PaddedUsize(pub(super) AtomicUsize);

#[repr(align(64))]
struct WaiterStripe {
    table: Mutex<StripeTable>,
}

impl Default for WaiterStripe {
    fn default() -> Self {
        Self {
            table: Mutex::new(StripeTable::default()),
        }
    }
}

pub(super) enum ParkOutcome {
    RetryNow(Box<ParkedGoverned>),
    Parked {
        id: u64,
        gate: Arc<CreditGate>,
        arm_timer: bool,
    },
}

pub(super) enum ParkIfQueued {
    NotQueued(Box<ParkedGoverned>),
    Parked {
        id: u64,
        gate: Arc<CreditGate>,
        arm_timer: bool,
    },
}

/// 16-way scope-sharded, per-shard strict-FIFO registry of credit-exhausted
/// governed claims.
pub(crate) struct CreditWaiters {
    next_id: AtomicU64,
    shard_epochs: [PaddedU64; RELEASE_EPOCH_BUCKETS],
    scope_free_epochs: [PaddedU64; RELEASE_EPOCH_BUCKETS],
    shard_parked: [PaddedUsize; RELEASE_EPOCH_BUCKETS],
    total_parked: PaddedUsize,
    stripes: [WaiterStripe; WAITER_STRIPES],
    #[cfg(test)]
    woken_by_release: AtomicU64,
}

impl Default for CreditWaiters {
    fn default() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            shard_epochs: std::array::from_fn(|_| PaddedU64(AtomicU64::new(0))),
            scope_free_epochs: std::array::from_fn(|_| PaddedU64(AtomicU64::new(0))),
            shard_parked: std::array::from_fn(|_| PaddedUsize(AtomicUsize::new(0))),
            total_parked: PaddedUsize(AtomicUsize::new(0)),
            stripes: std::array::from_fn(|_| WaiterStripe::default()),
            #[cfg(test)]
            woken_by_release: AtomicU64::new(0),
        }
    }
}

impl CreditWaiters {
    fn stripe(&self, scope: &[u8]) -> Option<&WaiterStripe> {
        let idx = scope_stripe_idx(scope);
        self.stripes.get(idx).or_else(|| self.stripes.first())
    }

    fn alloc_id(&self) -> u64 {
        let mut id = self.next_id.fetch_add(1, Ordering::Relaxed);
        if id == 0 {
            id = self.next_id.fetch_add(1, Ordering::Relaxed);
        }
        id
    }

    pub(super) fn epoch(&self, scope: &[u8], shard_id: u64) -> (u64, u64) {
        let shard = self
            .shard_epochs
            .get(shard_bucket(scope, shard_id))
            .map_or(0, |slot| slot.0.load(Ordering::SeqCst));
        let free = self
            .scope_free_epochs
            .get(scope_bucket(scope))
            .map_or(0, |slot| slot.0.load(Ordering::SeqCst));
        (shard, free)
    }

    pub(super) fn has_waiters(&self, scope: &[u8], shard_id: u64) -> bool {
        self.shard_parked
            .get(shard_bucket(scope, shard_id))
            .is_some_and(|slot| slot.0.load(Ordering::Relaxed) > 0)
    }

    pub(super) fn released_batch(
        &self,
        router_waiters: Option<&Waiters>,
        scope: &[u8],
        shards_released: &[(u64, usize)],
        free: usize,
    ) {
        for &(shard_id, _) in shards_released {
            if let Some(slot) = self.shard_epochs.get(shard_bucket(scope, shard_id)) {
                slot.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        if free > 0
            && let Some(slot) = self.scope_free_epochs.get(scope_bucket(scope))
        {
            slot.0.fetch_add(1, Ordering::SeqCst);
        }
        if self.total_parked.0.load(Ordering::SeqCst) == 0 {
            return;
        }
        let Some(stripe) = self.stripe(scope) else {
            return;
        };
        let mut batch = WakeBatch::default();
        {
            let mut table = stripe.table.lock().unwrap_or_else(PoisonError::into_inner);
            drain_released_in_stripe(
                &mut table,
                (&self.shard_parked, &self.total_parked),
                scope,
                shards_released,
                free,
                &mut batch,
            );
        }
        batch.flush(
            router_waiters,
            #[cfg(test)]
            &self.woken_by_release,
        );
    }

    #[cfg(test)]
    pub(super) fn released(
        &self,
        router_waiters: Option<&Waiters>,
        scope: &[u8],
        shard_id: u64,
        released_count: usize,
        free: usize,
    ) {
        self.released_batch(router_waiters, scope, &[(shard_id, released_count)], free);
    }

    pub(super) fn wake_available(
        &self,
        router_waiters: Option<&Waiters>,
        scope: &[u8],
        shard_id: u64,
        lease_available: usize,
        owner_free: usize,
    ) {
        if (lease_available == 0 && owner_free == 0)
            || self.total_parked.0.load(Ordering::Acquire) == 0
        {
            return;
        }
        self.released_batch(
            router_waiters,
            scope,
            &[(shard_id, lease_available)],
            owner_free,
        );
    }

    pub(crate) fn on_policy_change(
        &self,
        router_waiters: &Waiters,
        scope: &[u8],
        still_governed: bool,
    ) {
        if let Some(slot) = self.scope_free_epochs.get(scope_bucket(scope)) {
            slot.0.fetch_add(1, Ordering::SeqCst);
        }
        if self.total_parked.0.load(Ordering::SeqCst) == 0 {
            return;
        }
        let Some(stripe) = self.stripe(scope) else {
            return;
        };
        let mut batch = WakeBatch::default();
        {
            let mut table = stripe.table.lock().unwrap_or_else(PoisonError::into_inner);
            drain_policy_change_in_stripe(
                &mut table,
                (&self.shard_parked, &self.total_parked),
                scope,
                still_governed,
                &mut batch,
            );
        }
        batch.flush(
            Some(router_waiters),
            #[cfg(test)]
            &self.woken_by_release,
        );
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.stripes
            .iter()
            .map(|s| {
                s.table
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .by_scope
                    .values()
                    .flat_map(|st| st.shards.values())
                    .map(|sq| sq.waiters.len())
                    .sum::<usize>()
            })
            .sum()
    }

    #[cfg(test)]
    pub(super) fn armed_timer_count(&self) -> usize {
        self.stripes
            .iter()
            .map(|s| {
                s.table
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .by_scope
                    .values()
                    .flat_map(|st| st.shards.values())
                    .filter(|sq| sq.timer_holder.is_some())
                    .count()
            })
            .sum()
    }

    #[cfg(test)]
    pub(super) fn free_in_flight(&self, scope: &[u8]) -> usize {
        self.stripe(scope).map_or(0, |s| {
            s.table
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .by_scope
                .get(scope)
                .map_or(0, |st| st.free_in_flight.load(Ordering::Relaxed))
        })
    }

    #[cfg(test)]
    pub(super) fn woken_by_release(&self) -> u64 {
        self.woken_by_release.load(Ordering::Relaxed)
    }
}
