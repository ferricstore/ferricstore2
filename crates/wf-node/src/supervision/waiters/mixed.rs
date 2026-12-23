//! Whether the claims that wait for a type may all take the same Flows
//! (ADR-013). If so, whoever takes a Flow another claim was woken for leaves
//! it one that it can take, and no wake is passed on. Kept by epoch bucket:
//! types that share one count as one, which can only cost a wake.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// How long a bucket counts as mixed after a claim for other Flows came or
/// went, in milliseconds. One that no longer waits may still be claiming; no
/// claim takes nearly as long.
const KEPT_MS: u64 = 600_000;

/// What the claims of one bucket may take, written by the waiter thread alone.
#[derive(Default)]
pub(super) struct Mixed {
    /// The Flows the first that waits may take ([`super::Parked::takes`]); 0
    /// before any.
    kind: AtomicU64,
    /// How many that wait may take others.
    others: AtomicUsize,
    /// When one last came or went that may take others than those before it;
    /// 0 for never.
    differed: AtomicU64,
}

impl Mixed {
    /// A claim that may take `takes` begins to wait, beside others unless
    /// `first`.
    pub(super) fn parks(&self, takes: u64, first: bool, now_ms: u64) {
        let kind = self.kind.load(Ordering::SeqCst);
        if kind == takes {
            return;
        }
        if first {
            self.kind.store(takes, Ordering::SeqCst);
        } else {
            self.others.fetch_add(1, Ordering::SeqCst);
        }
        if kind != 0 {
            self.differed.store(now_ms.max(1), Ordering::SeqCst);
        }
    }

    /// A claim that may take `takes` waits no longer.
    pub(super) fn leaves(&self, takes: u64, now_ms: u64) {
        if self.kind.load(Ordering::SeqCst) != takes {
            self.others.fetch_sub(1, Ordering::SeqCst);
            self.differed.store(now_ms.max(1), Ordering::SeqCst);
        }
    }

    pub(super) fn is(&self, now_ms: u64) -> bool {
        let differed = self.differed.load(Ordering::SeqCst);
        self.others.load(Ordering::SeqCst) > 0
            || (differed > 0 && now_ms.saturating_sub(differed) < KEPT_MS)
    }
}
