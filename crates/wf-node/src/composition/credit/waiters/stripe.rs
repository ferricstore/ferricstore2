//! Per-stripe FIFO queues, hashing, and batch-wakeup helpers for
//! [`super::CreditWaiters`].

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use foldhash::{HashMap, HashMapExt};
use wf_application::commands::queue::Cancellation;

use crate::supervision::waiters::{Waiters, Wake};

use super::super::park::ParkedGoverned;
use super::gate::{CreditGate, FreeProbeGuard, backup_delay_for};
use super::{PaddedUsize, RELEASE_EPOCH_BUCKETS, RELEASE_EPOCH_MASK, WAITER_STRIPE_MASK};

fn fnv_mix(mut hash: u64, bytes: &[u8]) -> u64 {
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash ^= hash.wrapping_shr(30);
    hash = hash.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    hash ^= hash.wrapping_shr(27);
    hash = hash.wrapping_mul(0x94d0_49bb_1331_11eb);
    hash ^ hash.wrapping_shr(31)
}

fn scope_hash(scope: &[u8]) -> u64 {
    fnv_mix(0xcbf2_9ce4_8422_2325_u64, scope)
}

pub(super) fn scope_bucket(scope: &[u8]) -> usize {
    usize::try_from(scope_hash(scope) & RELEASE_EPOCH_MASK).unwrap_or(0)
}

pub(super) fn scope_stripe_idx(scope: &[u8]) -> usize {
    usize::try_from(scope_hash(scope) & WAITER_STRIPE_MASK).unwrap_or(0)
}

pub(super) fn shard_bucket(scope: &[u8], shard_id: u64) -> usize {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for &byte in scope {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let hash = fnv_mix(hash, &shard_id.to_le_bytes());
    usize::try_from(hash & RELEASE_EPOCH_MASK).unwrap_or(0)
}

pub(super) struct CreditWaiter {
    pub(super) gate: Arc<CreditGate>,
    pub(super) cancellation: Option<Cancellation>,
}

impl CreditWaiter {
    pub(super) fn is_cancelled(&self) -> bool {
        self.cancellation
            .as_ref()
            .is_some_and(Cancellation::is_cancelled)
    }
}

#[derive(Default)]
pub(super) struct ShardQueue {
    pub(super) waiters: BTreeMap<u64, CreditWaiter>,
    /// Waiter id that currently holds the single backup timer for this queue.
    pub(super) timer_holder: Option<u64>,
    /// Active backup-timer head probes in flight for this queue.
    pub(super) head_probes: usize,
}

impl ShardQueue {
    pub(super) fn promote_head(&mut self, timers: &mut Vec<(Arc<CreditGate>, Instant)>) {
        if self.timer_holder.is_some() || self.head_probes > 0 {
            return;
        }
        if let Some((&head_id, head)) = self.waiters.first_key_value() {
            self.timer_holder = Some(head_id);
            if let Some(due) = Instant::now().checked_add(backup_delay_for(head_id)) {
                timers.push((Arc::clone(&head.gate), due));
            }
        }
    }

    pub(super) fn remove_id(
        &mut self,
        id: u64,
        parked_counter: Option<&PaddedUsize>,
        total_parked: &PaddedUsize,
    ) {
        if self.waiters.remove(&id).is_some() {
            if let Some(counter) = parked_counter {
                counter.0.fetch_sub(1, Ordering::Relaxed);
            }
            total_parked.0.fetch_sub(1, Ordering::Relaxed);
        }
        if self.timer_holder == Some(id) {
            self.timer_holder = None;
        }
    }

    pub(super) fn is_idle(&self) -> bool {
        self.waiters.is_empty() && self.head_probes == 0
    }
}

pub(super) struct ScopeState {
    pub(super) shards: HashMap<u64, ShardQueue>,
    pub(super) free_in_flight: Arc<AtomicUsize>,
}

impl Default for ScopeState {
    fn default() -> Self {
        Self {
            shards: HashMap::new(),
            free_in_flight: Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl ScopeState {
    pub(super) fn is_idle(&self) -> bool {
        self.shards.is_empty() && self.free_in_flight.load(Ordering::Relaxed) == 0
    }
}

#[derive(Default)]
pub(super) struct StripeTable {
    pub(super) by_scope: HashMap<Vec<u8>, ScopeState>,
}

#[derive(Default)]
pub(super) struct WakeBatch {
    pub(super) woken: Vec<(ParkedGoverned, Wake)>,
    pub(super) remove_tags: Vec<u64>,
    pub(super) arm_timers: Vec<(Arc<CreditGate>, Instant)>,
}

impl WakeBatch {
    pub(super) fn flush(
        self,
        router_waiters: Option<&Waiters>,
        #[cfg(test)] woken_by_release: &std::sync::atomic::AtomicU64,
    ) {
        if let Some(waiters) = router_waiters {
            if !self.remove_tags.is_empty() {
                waiters.remove_many(self.remove_tags);
            }
            for (gate, due) in self.arm_timers {
                gate.request_timer(due, waiters);
            }
        }
        for (task, wake) in self.woken {
            #[cfg(test)]
            if wake == Wake::Retry {
                woken_by_release.fetch_add(1, Ordering::Relaxed);
            }
            task.resume(&wake);
        }
    }
}

fn pop_waiter(
    sq: &mut ShardQueue,
    parked_counter: Option<&PaddedUsize>,
    total_parked: &PaddedUsize,
) -> Option<(u64, CreditWaiter)> {
    let (id, waiter) = sq.waiters.pop_first()?;
    if sq.timer_holder == Some(id) {
        sq.timer_holder = None;
    }
    if let Some(counter) = parked_counter {
        counter.0.fetch_sub(1, Ordering::Relaxed);
    }
    total_parked.0.fetch_sub(1, Ordering::Relaxed);
    Some((id, waiter))
}

fn push_tag(tags: &mut Vec<u64>, tag: u64) {
    if tag != 0 {
        tags.push(tag);
    }
}

fn drain_shard_queue(
    sq: &mut ShardQueue,
    parked_counter: Option<&PaddedUsize>,
    total_parked: &PaddedUsize,
    budget: &mut usize,
    out: &mut WakeBatch,
) {
    while *budget > 0 {
        let Some((id, waiter)) = pop_waiter(sq, parked_counter, total_parked) else {
            break;
        };
        if waiter.is_cancelled() {
            if let Some((task, tag)) = waiter.gate.take_with_tag() {
                push_tag(&mut out.remove_tags, tag);
                out.woken.push((task, Wake::Cancelled));
            }
            continue;
        }
        if let Some((mut task, tag)) = waiter.gate.take_with_tag() {
            *budget = budget.saturating_sub(1);
            task.orig_id = Some(id);
            push_tag(&mut out.remove_tags, tag);
            out.woken.push((task, Wake::Retry));
        }
    }
}

fn drain_global_fifo_free(
    scope_state: &mut ScopeState,
    scope: &[u8],
    (shard_parked, total_parked): (&[PaddedUsize; RELEASE_EPOCH_BUCKETS], &PaddedUsize),
    free: usize,
    out: &mut WakeBatch,
) {
    let in_flight = scope_state.free_in_flight.load(Ordering::Relaxed);
    let mut budget = free.saturating_sub(in_flight);
    while budget > 0 {
        let oldest_shard = scope_state
            .shards
            .iter()
            .filter_map(|(&shard_id, sq)| {
                let (&head_id, _) = sq.waiters.first_key_value()?;
                Some((head_id, shard_id))
            })
            .min_by_key(|&(head_id, _)| head_id)
            .map(|(_, shard_id)| shard_id);
        let Some(shard_id) = oldest_shard else {
            break;
        };
        let Some(sq) = scope_state.shards.get_mut(&shard_id) else {
            break;
        };
        let counter = shard_parked.get(shard_bucket(scope, shard_id));
        let Some((id, waiter)) = pop_waiter(sq, counter, total_parked) else {
            break;
        };
        if waiter.is_cancelled() {
            if let Some((task, tag)) = waiter.gate.take_with_tag() {
                push_tag(&mut out.remove_tags, tag);
                out.woken.push((task, Wake::Cancelled));
            }
            continue;
        }
        if let Some((mut task, tag)) = waiter.gate.take_with_tag() {
            budget = budget.saturating_sub(1);
            scope_state.free_in_flight.fetch_add(1, Ordering::Relaxed);
            task.orig_id = Some(id);
            task.free_guard = Some(FreeProbeGuard::new(Arc::clone(&scope_state.free_in_flight)));
            push_tag(&mut out.remove_tags, tag);
            out.woken.push((task, Wake::Retry));
        }
    }
}

pub(super) fn drain_released_in_stripe(
    table: &mut StripeTable,
    counters: (&[PaddedUsize; RELEASE_EPOCH_BUCKETS], &PaddedUsize),
    scope: &[u8],
    shards_released: &[(u64, usize)],
    free: usize,
    out: &mut WakeBatch,
) {
    if let Some(scope_state) = table.by_scope.get_mut(scope) {
        for &(shard_id, count) in shards_released {
            if count == 0 {
                continue;
            }
            if let Some(sq) = scope_state.shards.get_mut(&shard_id) {
                let counter = counters.0.get(shard_bucket(scope, shard_id));
                let mut budget = count;
                drain_shard_queue(sq, counter, counters.1, &mut budget, out);
            }
        }
        if free > 0 {
            drain_global_fifo_free(scope_state, scope, counters, free, out);
        }
    }
    promote_and_prune_scope(table, scope, out);
}

pub(super) fn drain_policy_change_in_stripe(
    table: &mut StripeTable,
    counters: (&[PaddedUsize; RELEASE_EPOCH_BUCKETS], &PaddedUsize),
    scope: &[u8],
    still_governed: bool,
    out: &mut WakeBatch,
) {
    if let Some(scope_state) = table.by_scope.get_mut(scope) {
        for (&shard_id, sq) in &mut scope_state.shards {
            let counter = counters.0.get(shard_bucket(scope, shard_id));
            let mut budget = if still_governed { 1 } else { usize::MAX };
            drain_shard_queue(sq, counter, counters.1, &mut budget, out);
        }
    }
    promote_and_prune_scope(table, scope, out);
}

pub(super) fn promote_and_prune_scope(stripe: &mut StripeTable, scope: &[u8], out: &mut WakeBatch) {
    let remove_scope = if let Some(scope_state) = stripe.by_scope.get_mut(scope) {
        scope_state.shards.retain(|_, sq| {
            sq.promote_head(&mut out.arm_timers);
            !sq.is_idle()
        });
        scope_state.is_idle()
    } else {
        false
    };
    if remove_scope {
        stripe.by_scope.remove(scope);
    }
}
