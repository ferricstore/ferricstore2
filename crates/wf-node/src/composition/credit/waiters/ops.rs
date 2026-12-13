//! Park and probe-lifecycle operations on [`super::CreditWaiters`].

use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};

use wf_application::commands::queue::Cancellation;

use crate::supervision::waiters::Waiters;

use super::super::super::router::Router;
use super::super::park::ParkedGoverned;
use super::gate::{CreditGate, HeadProbeGuard};
use super::stripe::{CreditWaiter, ScopeState, WakeBatch, promote_and_prune_scope, shard_bucket};
use super::{CreditWaiters, ParkIfQueued, ParkOutcome};

impl CreditWaiters {
    pub(in super::super) fn park_with_id(
        &self,
        scope: &[u8],
        shard_id: u64,
        seen_epoch: Option<(u64, u64)>,
        cancellation: Option<Cancellation>,
        mut task: ParkedGoverned,
    ) -> ParkOutcome {
        let Some(stripe) = self.stripe(scope) else {
            return ParkOutcome::RetryNow(Box::new(task));
        };
        let (outcome, dropped_free, foreign_probe) = {
            let mut table = stripe.table.lock().unwrap_or_else(PoisonError::into_inner);
            self.total_parked.0.fetch_add(1, Ordering::SeqCst);
            if let Some(seen) = seen_epoch
                && self.epoch(scope, shard_id) != seen
            {
                self.total_parked.0.fetch_sub(1, Ordering::SeqCst);
                return ParkOutcome::RetryNow(Box::new(task));
            }
            let dropped_free = task.free_guard.take();
            let (matched_probe, foreign_probe) = match task.probe_guard.take() {
                Some(guard) if guard.matches(scope, shard_id) => {
                    guard.disarm();
                    (true, None)
                }
                other => (false, other),
            };
            let id = task.orig_id.take().unwrap_or_else(|| self.alloc_id());
            let gate = CreditGate::new(task);
            let waiter = CreditWaiter {
                gate: Arc::clone(&gate),
                cancellation,
            };
            let scope_state = table
                .by_scope
                .entry(scope.to_vec())
                .or_insert_with(ScopeState::default);
            let sq = scope_state.shards.entry(shard_id).or_default();
            if matched_probe {
                sq.head_probes = sq.head_probes.saturating_sub(1);
            }
            sq.waiters.insert(id, waiter);
            let arm_timer = sq.timer_holder.is_none() && sq.head_probes == 0;
            if arm_timer {
                sq.timer_holder = Some(id);
            }
            if let Some(counter) = self.shard_parked.get(shard_bucket(scope, shard_id)) {
                counter.0.fetch_add(1, Ordering::Relaxed);
            }
            (
                ParkOutcome::Parked {
                    id,
                    gate,
                    arm_timer,
                },
                dropped_free,
                foreign_probe,
            )
        };
        drop(dropped_free);
        drop(foreign_probe);
        outcome
    }

    #[cfg(test)]
    pub(in super::super) fn park(
        &self,
        scope: &[u8],
        shard_id: u64,
        seen_epoch: Option<(u64, u64)>,
        cancellation: Option<Cancellation>,
        task: ParkedGoverned,
    ) -> ParkOutcome {
        self.park_with_id(scope, shard_id, seen_epoch, cancellation, task)
    }

    pub(in super::super) fn park_if_queued(
        &self,
        scope: &[u8],
        shard_id: u64,
        cancellation: Option<Cancellation>,
        mut task: ParkedGoverned,
    ) -> ParkIfQueued {
        if !self.has_waiters(scope, shard_id) {
            return ParkIfQueued::NotQueued(Box::new(task));
        }
        let Some(stripe) = self.stripe(scope) else {
            return ParkIfQueued::NotQueued(Box::new(task));
        };
        let mut table = stripe.table.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(sq) = table
            .by_scope
            .get_mut(scope)
            .and_then(|s| s.shards.get_mut(&shard_id))
        else {
            return ParkIfQueued::NotQueued(Box::new(task));
        };
        if sq.waiters.is_empty() {
            return ParkIfQueued::NotQueued(Box::new(task));
        }
        if !task.request.governance.given {
            task.governed = None;
        }
        self.total_parked.0.fetch_add(1, Ordering::SeqCst);
        let id = task.orig_id.take().unwrap_or_else(|| self.alloc_id());
        let gate = CreditGate::new(task);
        sq.waiters.insert(
            id,
            CreditWaiter {
                gate: Arc::clone(&gate),
                cancellation,
            },
        );
        let arm_timer = sq.timer_holder.is_none() && sq.head_probes == 0;
        if arm_timer {
            sq.timer_holder = Some(id);
        }
        if let Some(counter) = self.shard_parked.get(shard_bucket(scope, shard_id)) {
            counter.0.fetch_add(1, Ordering::Relaxed);
        }
        ParkIfQueued::Parked {
            id,
            gate,
            arm_timer,
        }
    }

    pub(in super::super) fn begin_head_probe(
        &self,
        router: &Arc<Router>,
        scope: &[u8],
        shard_id: u64,
        id: u64,
    ) -> Option<HeadProbeGuard> {
        let stripe = self.stripe(scope)?;
        let mut table = stripe.table.lock().unwrap_or_else(PoisonError::into_inner);
        let scope_state = table.by_scope.get_mut(scope)?;
        let sq = scope_state.shards.get_mut(&shard_id)?;
        let counter = self.shard_parked.get(shard_bucket(scope, shard_id));
        sq.remove_id(id, counter, &self.total_parked);
        if sq.waiters.is_empty() {
            if sq.is_idle() {
                scope_state.shards.remove(&shard_id);
            }
            if scope_state.is_idle() {
                table.by_scope.remove(scope);
            }
            return None;
        }
        sq.head_probes = sq.head_probes.saturating_add(1);
        Some(HeadProbeGuard::new(
            Arc::downgrade(router),
            scope.to_vec(),
            shard_id,
        ))
    }

    pub(super) fn finish_head_probe(
        &self,
        router_waiters: Option<&Waiters>,
        scope: &[u8],
        shard_id: u64,
    ) {
        let Some(stripe) = self.stripe(scope) else {
            return;
        };
        let mut batch = WakeBatch::default();
        {
            let mut table = stripe.table.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(sq) = table
                .by_scope
                .get_mut(scope)
                .and_then(|s| s.shards.get_mut(&shard_id))
            {
                sq.head_probes = sq.head_probes.saturating_sub(1);
            }
            promote_and_prune_scope(&mut table, scope, &mut batch);
        }
        batch.flush(
            router_waiters,
            #[cfg(test)]
            &self.woken_by_release,
        );
    }

    pub(in super::super) fn remove_and_promote(
        &self,
        router_waiters: Option<&Waiters>,
        scope: &[u8],
        shard_id: u64,
        id: u64,
    ) {
        let Some(stripe) = self.stripe(scope) else {
            return;
        };
        let mut batch = WakeBatch::default();
        {
            let mut table = stripe.table.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(sq) = table
                .by_scope
                .get_mut(scope)
                .and_then(|s| s.shards.get_mut(&shard_id))
            {
                let counter = self.shard_parked.get(shard_bucket(scope, shard_id));
                sq.remove_id(id, counter, &self.total_parked);
            }
            promote_and_prune_scope(&mut table, scope, &mut batch);
        }
        batch.flush(
            router_waiters,
            #[cfg(test)]
            &self.woken_by_release,
        );
    }
}
