//! What ends a waiting claim before its time: its client is gone, or its
//! user may not do any more what it could as the claim began (ADR-062).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use crate::authorization::{Session, Standing};

/// Global monotonic counter bumped whenever any [`Closed`] is set or a user
/// changes, letting waiter boards skip quiet O(N) scans.
static CANCEL_EPOCH: AtomicU64 = AtomicU64::new(0);

/// Set once who waits is gone: a connection, a request or a subscription.
/// Clones share one flag.
#[derive(Clone, Debug, Default)]
pub struct Closed(Arc<AtomicBool>);

impl Closed {
    /// A flag that is not set.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the flag for every clone.
    pub fn cancel(&self) {
        if !self.0.swap(true, Ordering::AcqRel) {
            CANCEL_EPOCH.fetch_add(1, Ordering::Release);
        }
    }

    /// Whether any clone was cancelled.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    /// What cancels a waiting claim of `session`'s user: this, a change of
    /// what the user may do now, or the user's end by the clock `now_ms`,
    /// in milliseconds since the epoch (ADR-062). The claim replies with no
    /// Flows then, and what the client asks next is checked as the user
    /// stands.
    ///
    /// ```
    /// use wf_application::authorization::{User, Users};
    /// use wf_application::commands::queue::Closed;
    ///
    /// let users = Users::default();
    /// let closed = Closed::new();
    /// let waits = closed.of(&users.open(), || 1_000);
    /// assert!(!waits.is_cancelled());
    /// // Whoever waits as `default` may do nothing any more.
    /// users.put(b"default", Some(User::new()));
    /// assert!(waits.is_cancelled() && !closed.is_cancelled());
    /// ```
    #[must_use]
    pub fn of(&self, session: &Session, now_ms: fn() -> i64) -> Cancellation {
        Cancellation {
            closed: self.clone(),
            caller: session.standing(now_ms),
        }
    }
}

/// Cancels a waiting claim; clones share one flag.
#[derive(Clone, Debug, Default)]
pub struct Cancellation {
    closed: Closed,
    /// The rights the claim waits with.
    caller: Option<Standing>,
}

impl Cancellation {
    /// A flag that is not set, for a claim of nobody in particular.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Global monotonic counter bumped whenever any cancellation fires.
    #[must_use]
    pub fn global_epoch() -> u64 {
        CANCEL_EPOCH.load(Ordering::Acquire)
    }

    /// Has the waiter boards look for claims whose users' rights changed.
    pub(crate) fn look_again() {
        CANCEL_EPOCH.fetch_add(1, Ordering::Release);
    }

    /// Sets the flag for every clone.
    pub fn cancel(&self) {
        self.closed.cancel();
    }

    /// Whether any clone was cancelled, or the rights of who waits changed.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.closed.is_cancelled() || self.caller.as_ref().is_some_and(Standing::over)
    }
}

impl PartialEq for Cancellation {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.closed.0, &other.closed.0)
    }
}

impl Eq for Cancellation {}
