//! Whether the node knows every user (ADR-063). A group's member starts with
//! the users of its last snapshot, or none, and hears of the others as it
//! catches up; that no user has a password it knows only then.

use std::sync::atomic::Ordering;

use super::Users;

impl Users {
    /// Says that there may be users who are not here yet, until
    /// [`Self::complete`]. Until then no one is let in without a password.
    ///
    /// ```
    /// use wf_application::authorization::Users;
    ///
    /// let users = Users::default();
    /// assert!(users.known() && !users.open().auth_pending());
    ///
    /// // A group's member that starts knows no user of the group.
    /// users.expect_more();
    /// assert!(!users.known() && users.open().auth_pending());
    ///
    /// // It caught up, and there is none.
    /// users.complete();
    /// assert!(users.known() && !users.open().auth_pending());
    /// ```
    pub fn expect_more(&self) {
        self.hot.partial.store(true, Ordering::Release);
    }

    /// Says that every user is here, but for changes that are under way.
    pub fn complete(&self) {
        self.hot.partial.store(false, Ordering::Release);
    }

    /// Whether there may be users who are not here yet.
    #[must_use]
    pub fn partial(&self) -> bool {
        self.hot.partial.load(Ordering::Acquire)
    }

    /// Whether it is known if a new connection must sign in: every user is
    /// here, or one with a password.
    #[must_use]
    pub fn known(&self) -> bool {
        !self.partial() || self.read().auth_required()
    }
}
