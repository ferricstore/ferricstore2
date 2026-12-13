//! Single-fire wakeup gate and RAII probe guards for [`super::CreditWaiters`].
//!
//! Each parked credit waiter owns one [`CreditGate`] shared between its FIFO
//! slot in `CreditWaiters` and its companion entry in `Router::waiters`.
//! Only the head of a `(scope, shard_id)` queue arms a backup timer; when that
//! timer fires with `Wake::Retry`, a [`HeadProbeGuard`] tracks the in-flight
//! probe so non-head waiters never arm redundant timers while the head probes,
//! and promotes the next head automatically on drop if the probe completes
//! without re-parking.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

use crate::supervision::waiters::Waiters;

use super::super::super::router::Router;
use super::super::park::ParkedGoverned;

/// Backup retry delay for the head credit-exhausted claim of a shard queue
/// (covers lease-TTL expiry, cross-shard reclaim, and external
/// `FLOW.LIMIT.RELEASE` commands). Production adds deterministic `[0, 60)` ms
/// jitter; unit tests use 2 s so only a durable release wakes them in time.
#[cfg(not(test))]
const CREDIT_BACKUP_DELAY: Duration = Duration::from_millis(120);
#[cfg(not(test))]
const CREDIT_BACKUP_JITTER_MS: u64 = 60;
#[cfg(test)]
const CREDIT_BACKUP_DELAY: Duration = Duration::from_secs(2);

#[cfg(not(test))]
pub(in super::super) fn backup_delay_for(waiter_id: u64) -> Duration {
    let jitter = waiter_id
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_shr(32)
        .checked_rem(CREDIT_BACKUP_JITTER_MS)
        .unwrap_or(0);
    CREDIT_BACKUP_DELAY.saturating_add(Duration::from_millis(jitter))
}

#[cfg(test)]
pub(in super::super) const fn backup_delay_for(_waiter_id: u64) -> Duration {
    CREDIT_BACKUP_DELAY
}

struct GateState {
    task: Option<ParkedGoverned>,
    backup_tag: u64,
    pending_due: Option<Instant>,
}

/// Dual-trigger single-fire gate shared between [`super::CreditWaiters`] and
/// the companion entry parked in `Router::waiters`.
pub(in super::super) struct CreditGate {
    state: Mutex<GateState>,
}

impl CreditGate {
    pub(super) fn new(task: ParkedGoverned) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(GateState {
                task: Some(task),
                backup_tag: 0,
                pending_due: None,
            }),
        })
    }

    pub(in super::super) fn is_live(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .task
            .is_some()
    }

    /// Takes the task when the companion `Router::waiters` entry fires (the
    /// board entry is already unlinked).
    pub(in super::super) fn take(&self) -> Option<ParkedGoverned> {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        guard.backup_tag = 0;
        guard.pending_due = None;
        guard.task.take()
    }

    /// Takes the task and its companion `Router::waiters` backup tag (if
    /// registered) when a durable credit release or policy update wakes it.
    pub(super) fn take_with_tag(&self) -> Option<(ParkedGoverned, u64)> {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let task = guard.task.take()?;
        guard.pending_due = None;
        let tag = std::mem::take(&mut guard.backup_tag);
        Some((task, tag))
    }

    /// Arms a backup timer on this gate when it is promoted to queue head.
    /// If `attach_backup` has not yet registered its `Router::waiters` tag,
    /// records `pending_due` so `attach_backup` arms it immediately after park.
    pub(super) fn request_timer(&self, due: Instant, waiters: &Waiters) {
        let tag = {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if guard.task.is_none() {
                return;
            }
            if guard.backup_tag != 0 {
                Some(guard.backup_tag)
            } else {
                guard.pending_due = Some(due);
                None
            }
        };
        if let Some(tag) = tag {
            waiters.arm_timer(tag, due);
        }
    }

    /// Records the companion `Router::waiters` tag while live (arming any
    /// deferred head promotion timer), or evicts `tag` if already woken.
    pub(in super::super) fn attach_backup(&self, tag: u64, waiters: &Waiters) {
        let (already_taken, pending_due) = {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if guard.task.is_some() {
                guard.backup_tag = tag;
                (false, guard.pending_due.take())
            } else {
                (true, None)
            }
        };
        if already_taken {
            waiters.remove(tag);
        } else if let Some(due) = pending_due {
            waiters.arm_timer(tag, due);
        }
    }
}

/// RAII counter guard bounding sibling-shard wakeups driven by global `free`
/// credits so repeated releases cannot over-wake herds for the same free pool.
pub(in super::super) struct FreeProbeGuard {
    counter: Arc<AtomicUsize>,
}

impl FreeProbeGuard {
    pub(super) fn new(counter: Arc<AtomicUsize>) -> Self {
        Self { counter }
    }
}

impl Drop for FreeProbeGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::Release);
    }
}

/// RAII guard for the single in-flight backup-timer head probe of a
/// `(scope, shard_id)` queue. Re-parking disarms it inside the stripe lock;
/// dropping it promotes the next head waiter's backup timer automatically.
pub(in super::super) struct HeadProbeGuard {
    router: Weak<Router>,
    scope: Vec<u8>,
    shard_id: u64,
    disarmed: bool,
}

impl HeadProbeGuard {
    pub(super) fn new(router: Weak<Router>, scope: Vec<u8>, shard_id: u64) -> Self {
        Self {
            router,
            scope,
            shard_id,
            disarmed: false,
        }
    }

    pub(super) fn matches(&self, scope: &[u8], shard_id: u64) -> bool {
        self.shard_id == shard_id && self.scope.as_slice() == scope
    }

    pub(super) fn disarm(mut self) {
        self.disarmed = true;
    }
}

impl Drop for HeadProbeGuard {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        if let Some(router) = self.router.upgrade() {
            router.running.credit_waiters.finish_head_probe(
                Some(&router.waiters),
                &self.scope,
                self.shard_id,
            );
        }
    }
}
