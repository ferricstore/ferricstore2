//! Event-driven registry of single-slot governed claims waiting for durable
//! credit releases (`Op::Release`), embedded inside [`super::running::Running`].
//!
//! Each parked claim shares a single-fire [`CreditGate`] between this table
//! (woken immediately when `Op::Release` completes durably) and a companion
//! backup timer in `Router::waiters` (handling cancellation, shutdown, and
//! 120 ms lease-TTL/cross-shard fallback) with zero additional OS threads.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use wf_application::commands::queue::Cancellation;

use crate::supervision::waiters::{Waiters, Wake};

use super::park::ParkedGoverned;

/// Number of release-epoch buckets (power of two).
const RELEASE_EPOCH_BUCKETS: usize = 64;
const RELEASE_EPOCH_MASK: u64 = 63;

#[repr(align(64))]
struct PaddedU64(AtomicU64);

#[repr(align(64))]
struct PaddedUsize(AtomicUsize);

struct GateState {
    task: Option<ParkedGoverned>,
    backup_tag: u64,
}

/// Dual-trigger single-fire gate shared between [`CreditWaiters`] and the
/// companion backup timer parked in `Router::waiters`.
pub(super) struct CreditGate {
    state: Mutex<GateState>,
}

impl CreditGate {
    fn new(task: ParkedGoverned) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(GateState {
                task: Some(task),
                backup_tag: 0,
            }),
        })
    }

    pub(super) fn is_live(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .task
            .is_some()
    }

    /// Takes the task when the companion backup timer fires (the timer entry
    /// is already unlinked from `Router::waiters`).
    pub(super) fn take(&self) -> Option<ParkedGoverned> {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        guard.backup_tag = 0;
        guard.task.take()
    }

    /// Takes the task and its companion `Router::waiters` backup tag (if
    /// registered) when a durable credit release wakes it.
    fn take_with_tag(&self) -> Option<(ParkedGoverned, u64)> {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let task = guard.task.take()?;
        let tag = std::mem::take(&mut guard.backup_tag);
        Some((task, tag))
    }

    /// Records the companion `Router::waiters` backup tag while live, or
    /// immediately evicts `tag` if a credit release already took the task.
    pub(super) fn attach_backup(&self, tag: u64, waiters: &Waiters) {
        let already_taken = {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if guard.task.is_some() {
                guard.backup_tag = tag;
                false
            } else {
                true
            }
        };
        if already_taken {
            waiters.remove(tag);
        }
    }
}

struct CreditWaiter {
    gate: Arc<CreditGate>,
    cancellation: Option<Cancellation>,
}

impl CreditWaiter {
    fn is_cancelled(&self) -> bool {
        self.cancellation
            .as_ref()
            .is_some_and(Cancellation::is_cancelled)
    }
}

#[derive(Default)]
struct WaiterTable {
    next_id: u64,
    by_scope: HashMap<Vec<u8>, HashMap<u64, BTreeMap<u64, CreditWaiter>>>,
}

pub(super) enum ParkOutcome {
    RetryNow(Box<ParkedGoverned>),
    Parked { id: u64, gate: Arc<CreditGate> },
}

/// Per-scope, per-shard FIFO registry of credit-exhausted governed claims.
pub(crate) struct CreditWaiters {
    shard_epochs: [PaddedU64; RELEASE_EPOCH_BUCKETS],
    scope_free_epochs: [PaddedU64; RELEASE_EPOCH_BUCKETS],
    shard_parked: [PaddedUsize; RELEASE_EPOCH_BUCKETS],
    total_parked: PaddedUsize,
    table: Mutex<WaiterTable>,
    #[cfg(test)]
    woken_by_release: AtomicU64,
}

impl Default for CreditWaiters {
    fn default() -> Self {
        Self {
            shard_epochs: std::array::from_fn(|_| PaddedU64(AtomicU64::new(0))),
            scope_free_epochs: std::array::from_fn(|_| PaddedU64(AtomicU64::new(0))),
            shard_parked: std::array::from_fn(|_| PaddedUsize(AtomicUsize::new(0))),
            total_parked: PaddedUsize(AtomicUsize::new(0)),
            table: Mutex::new(WaiterTable::default()),
            #[cfg(test)]
            woken_by_release: AtomicU64::new(0),
        }
    }
}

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

fn scope_bucket(scope: &[u8]) -> usize {
    let hash = fnv_mix(0xcbf2_9ce4_8422_2325_u64, scope);
    usize::try_from(hash & RELEASE_EPOCH_MASK).unwrap_or(0)
}

fn shard_bucket(scope: &[u8], shard_id: u64) -> usize {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for &byte in scope {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let hash = fnv_mix(hash, &shard_id.to_le_bytes());
    usize::try_from(hash & RELEASE_EPOCH_MASK).unwrap_or(0)
}

fn drain_queue(
    queue: &mut BTreeMap<u64, CreditWaiter>,
    parked_counter: Option<&PaddedUsize>,
    total_parked: &PaddedUsize,
    budget: &mut usize,
    out: &mut Vec<(ParkedGoverned, Wake, u64)>,
) {
    while *budget > 0 {
        let Some((_, waiter)) = queue.pop_first() else {
            break;
        };
        if let Some(counter) = parked_counter {
            counter.0.fetch_sub(1, Ordering::Relaxed);
        }
        total_parked.0.fetch_sub(1, Ordering::Relaxed);
        if waiter.is_cancelled() {
            if let Some((task, tag)) = waiter.gate.take_with_tag() {
                out.push((task, Wake::Cancelled, tag));
            }
            continue;
        }
        if let Some((task, tag)) = waiter.gate.take_with_tag() {
            *budget = budget.saturating_sub(1);
            out.push((task, Wake::Retry, tag));
        }
    }
}

fn wake_scope_waiters(
    table: &mut WaiterTable,
    (shard_parked, total_parked): (&[PaddedUsize; RELEASE_EPOCH_BUCKETS], &PaddedUsize),
    scope: &[u8],
    shard_id: u64,
    (released_count, free): (usize, usize),
    out: &mut Vec<(ParkedGoverned, Wake, u64)>,
) {
    let Some(shards) = table.by_scope.get_mut(scope) else {
        return;
    };
    let mut budget = released_count;
    if let Some(queue) = shards.get_mut(&shard_id) {
        let counter = shard_parked.get(shard_bucket(scope, shard_id));
        drain_queue(queue, counter, total_parked, &mut budget, out);
        if queue.is_empty() {
            shards.remove(&shard_id);
        }
    }
    let mut free_budget = free;
    if free_budget > 0 {
        shards.retain(|&sibling_shard, queue| {
            let counter = shard_parked.get(shard_bucket(scope, sibling_shard));
            drain_queue(queue, counter, total_parked, &mut free_budget, out);
            !queue.is_empty()
        });
    }
    if shards.is_empty() {
        table.by_scope.remove(scope);
    }
}

impl CreditWaiters {
    /// Captures the current release epoch pair for `(scope, shard_id)` before
    /// sending a spend so any release landing before [`Self::park`] is never
    /// missed.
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

    /// Lock-free check for whether `(scope, shard_id)` currently has parked
    /// credit waiters (used to skip multi-credit chunk prefetch under contention).
    pub(super) fn has_waiters(&self, scope: &[u8], shard_id: u64) -> bool {
        self.shard_parked
            .get(shard_bucket(scope, shard_id))
            .is_some_and(|slot| slot.0.load(Ordering::Relaxed) > 0)
    }

    pub(super) fn park(
        &self,
        scope: &[u8],
        shard_id: u64,
        seen_epoch: Option<(u64, u64)>,
        cancellation: Option<Cancellation>,
        task: ParkedGoverned,
    ) -> ParkOutcome {
        let mut table = self.table.lock().unwrap_or_else(PoisonError::into_inner);
        // Publish presence with SeqCst before reading epochs so a concurrent
        // lock-free `released()` cannot miss both our presence and its own bump.
        self.total_parked.0.fetch_add(1, Ordering::SeqCst);
        if let Some(seen) = seen_epoch
            && self.epoch(scope, shard_id) != seen
        {
            self.total_parked.0.fetch_sub(1, Ordering::SeqCst);
            return ParkOutcome::RetryNow(Box::new(task));
        }
        let id = table.next_id;
        table.next_id = table.next_id.saturating_add(1);
        let gate = CreditGate::new(task);
        let waiter = CreditWaiter {
            gate: Arc::clone(&gate),
            cancellation,
        };
        table
            .by_scope
            .entry(scope.to_vec())
            .or_default()
            .entry(shard_id)
            .or_default()
            .insert(id, waiter);
        if let Some(counter) = self.shard_parked.get(shard_bucket(scope, shard_id)) {
            counter.0.fetch_add(1, Ordering::Relaxed);
        }
        ParkOutcome::Parked { id, gate }
    }

    pub(super) fn remove(&self, scope: &[u8], shard_id: u64, id: u64) {
        let mut table = self.table.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(shards) = table.by_scope.get_mut(scope) else {
            return;
        };
        let removed = shards
            .get_mut(&shard_id)
            .is_some_and(|queue| queue.remove(&id).is_some());
        if removed {
            if let Some(counter) = self.shard_parked.get(shard_bucket(scope, shard_id)) {
                counter.0.fetch_sub(1, Ordering::Relaxed);
            }
            self.total_parked.0.fetch_sub(1, Ordering::Relaxed);
        }
        if shards.get(&shard_id).is_some_and(BTreeMap::is_empty) {
            shards.remove(&shard_id);
        }
        if shards.is_empty() {
            table.by_scope.remove(scope);
        }
    }

    /// Wakes up to `released_count` live waiters parked on `(scope, shard_id)`
    /// in FIFO order, plus up to `free` waiters on sibling shards when global
    /// free credits are available on `scope`, evicting each woken waiter's
    /// companion backup entry from `router_waiters` immediately.
    pub(super) fn released(
        &self,
        router_waiters: Option<&Waiters>,
        scope: &[u8],
        shard_id: u64,
        released_count: usize,
        free: usize,
    ) {
        if let Some(slot) = self.shard_epochs.get(shard_bucket(scope, shard_id)) {
            slot.0.fetch_add(1, Ordering::SeqCst);
        }
        if free > 0
            && let Some(slot) = self.scope_free_epochs.get(scope_bucket(scope))
        {
            slot.0.fetch_add(1, Ordering::SeqCst);
        }
        // Lock-free fast path when no governed claims are parked on credits.
        if self.total_parked.0.load(Ordering::SeqCst) == 0 {
            return;
        }
        let mut woken = Vec::new();
        {
            let mut table = self.table.lock().unwrap_or_else(PoisonError::into_inner);
            wake_scope_waiters(
                &mut table,
                (&self.shard_parked, &self.total_parked),
                scope,
                shard_id,
                (released_count, free),
                &mut woken,
            );
        }
        for (task, wake, backup_tag) in woken {
            if let Some(waiters) = router_waiters {
                waiters.remove(backup_tag);
            }
            #[cfg(test)]
            if wake == Wake::Retry {
                self.woken_by_release.fetch_add(1, Ordering::Relaxed);
            }
            task.resume(wake);
        }
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        let table = self.table.lock().unwrap_or_else(PoisonError::into_inner);
        table
            .by_scope
            .values()
            .flat_map(HashMap::values)
            .map(BTreeMap::len)
            .sum()
    }

    #[cfg(test)]
    pub(super) fn woken_by_release(&self) -> u64 {
        self.woken_by_release.load(Ordering::Relaxed)
    }
}
