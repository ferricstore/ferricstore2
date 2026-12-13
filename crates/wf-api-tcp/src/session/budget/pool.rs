//! Lock-free atomic permit pool backed by [`tokio::sync::Notify`] on the slow
//! path: uncontended `try_acquire` and `release` execute zero mutex locks,
//! avoiding `tokio::sync::Semaphore::add_permits`'s unconditional waiter mutex.

use std::sync::atomic::{AtomicUsize, Ordering, fence};

use tokio::sync::Notify;

/// RAII permit slice returned by [`AtomicPermitPool`]; auto-releases on drop
/// unless [`Self::forget`] transfers ownership to another guard.
pub(super) struct PoolPermit<'a> {
    pool: &'a AtomicPermitPool,
    count: usize,
}

impl PoolPermit<'_> {
    pub(super) fn forget(mut self) {
        self.count = 0;
    }
}

impl Drop for PoolPermit<'_> {
    fn drop(&mut self) {
        if self.count > 0 {
            self.pool.release(self.count);
        }
    }
}

struct WaiterGuard<'a> {
    waiters: &'a AtomicUsize,
}

impl<'a> WaiterGuard<'a> {
    fn enter(waiters: &'a AtomicUsize) -> Self {
        waiters.fetch_add(1, Ordering::SeqCst);
        Self { waiters }
    }
}

impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        self.waiters.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Lock-free counting permit pool with exact cancellation safety.
///
/// Not fair: a waiter can be overtaken by a later `try_acquire`. It serves
/// only limits with a single acquirer (one connection's reader); a limit
/// that connections share stays a FIFO `tokio::sync::Semaphore`.
pub(super) struct AtomicPermitPool {
    available: AtomicUsize,
    waiters: AtomicUsize,
    notify: Notify,
}

impl AtomicPermitPool {
    pub(super) fn new(initial: usize) -> Self {
        Self {
            available: AtomicUsize::new(initial),
            waiters: AtomicUsize::new(0),
            notify: Notify::new(),
        }
    }

    pub(super) fn available(&self) -> usize {
        self.available.load(Ordering::Acquire)
    }

    pub(super) fn try_acquire(&self, count: usize) -> Option<PoolPermit<'_>> {
        if count == 0 {
            return Some(PoolPermit {
                pool: self,
                count: 0,
            });
        }
        self.available
            .try_update(Ordering::AcqRel, Ordering::Acquire, |avail| {
                avail.checked_sub(count)
            })
            .ok()?;
        Some(PoolPermit { pool: self, count })
    }

    pub(super) async fn acquire(&self, count: usize) -> PoolPermit<'_> {
        if let Some(permit) = self.try_acquire(count) {
            return permit;
        }
        let _guard = WaiterGuard::enter(&self.waiters);
        loop {
            let mut notified = Box::pin(self.notify.notified());
            // Register in `Notify` before the fence + recheck so any concurrent
            // `release` either sees `waiters > 0` after our registration or its
            // `available` increment is visible to our `try_acquire`.
            notified.as_mut().enable();
            fence(Ordering::SeqCst);
            if let Some(permit) = self.try_acquire(count) {
                return permit;
            }
            notified.await;
        }
    }

    pub(super) fn release(&self, count: usize) {
        if count == 0 {
            return;
        }
        // `SeqCst` store paired with `SeqCst` load forms a Dekker barrier with
        // `WaiterGuard::enter` (`SeqCst`) + `acquire`'s `fence(SeqCst)` without
        // emitting a separate full fence on the hot release path.
        self.available.fetch_add(count, Ordering::SeqCst);
        if self.waiters.load(Ordering::SeqCst) > 0 {
            self.notify.notify_waiters();
        }
    }
}

/// Returns `need` from a cached `local` reserve if available, otherwise returns
/// `false`.
pub(super) fn take_local_usize(local: &AtomicUsize, need: usize) -> bool {
    local
        .try_update(Ordering::AcqRel, Ordering::Acquire, |avail| {
            avail.checked_sub(need)
        })
        .is_ok()
}

/// Returns `count` into `local` capped at `cap`, returning any overflow.
pub(super) fn put_local_usize(local: &AtomicUsize, count: usize, cap: usize) -> usize {
    let mut overflow = 0_usize;
    let _updated = local.try_update(Ordering::AcqRel, Ordering::Acquire, |avail| {
        let total = avail.saturating_add(count);
        overflow = total.saturating_sub(cap);
        Some(total.min(cap))
    });
    overflow
}

/// Returns `count` into `local` capped at `cap`, returning any overflow.
pub(super) fn put_local_u64(local: &std::sync::atomic::AtomicU64, count: u64, cap: u64) -> u64 {
    let mut overflow = 0_u64;
    let _updated = local.try_update(Ordering::AcqRel, Ordering::Acquire, |avail| {
        let total = avail.saturating_add(count);
        overflow = total.saturating_sub(cap);
        Some(total.min(cap))
    });
    overflow
}
