//! What a connection holds of its user (ADR-030).

use std::sync::Arc;
use std::time::Duration;

use super::compiled::CompiledUser;
use super::rights::{Rights, earlier};
use super::signed_in::SignedIn;
use super::user::User;

/// A connection's user: `default` until it authenticates, the revision of
/// the credentials it authenticated against, the changes to the users it
/// has seen, and whether it had to authenticate when it opened (Elixir's
/// `require_auth`, decided then: a connection opened before any password
/// goes on as `default`).
#[derive(Clone, Debug, Default)]
pub struct Session {
    pub(super) user: Option<Vec<u8>>,
    pub(super) revision: u64,
    pub(super) seen: u64,
    pub(super) auth_required: bool,
    /// Precompiled snapshot of this session's user captured at `seen`; allows
    /// lock-free command and key checks while `Users::generation() == seen`.
    pub(super) cached: Option<Arc<CompiledUser>>,
    /// The issuer of a temporary login (ADR-062), captured with it.
    pub(super) issuer: Option<Arc<CompiledUser>>,
}

impl PartialEq for Session {
    fn eq(&self, other: &Self) -> bool {
        self.user == other.user
            && self.revision == other.revision
            && self.seen == other.seen
            && self.auth_required == other.auth_required
    }
}

impl Eq for Session {}

impl Session {
    /// The user the connection runs as.
    #[must_use]
    pub fn user(&self) -> &[u8] {
        self.user.as_deref().unwrap_or(b"default")
    }

    /// The user it runs as, and how that user signed in when it began.
    #[must_use]
    pub fn signed_in(&self) -> SignedIn {
        match &self.cached {
            Some(own) => SignedIn::of(self.user(), own.user()),
            // As a connection starts where nothing gave it another user.
            None if self.is_open_default() => SignedIn::of(self.user(), &User::default_user()),
            None => SignedIn::ended(self.user()),
        }
    }

    /// Whether the connection must authenticate before anything but the
    /// handshake and `AUTH`.
    #[must_use]
    pub const fn auth_pending(&self) -> bool {
        self.auth_required && self.user.is_none()
    }

    /// Whether this session is the unmodified implicit `default` session at
    /// revision 0 with no pending auth requirement.
    #[must_use]
    pub(super) const fn is_open_default(&self) -> bool {
        self.user.is_none() && self.revision == 0 && !self.auth_required
    }

    /// Expiry timestamp of this session's cached user, if any; the earlier of
    /// its own and its issuer's for a temporary login.
    #[must_use]
    pub fn expires_at_ms(&self) -> Option<u64> {
        let ends = |user: &Option<Arc<CompiledUser>>| {
            user.as_deref().and_then(CompiledUser::expires_at_ms)
        };
        earlier(ends(&self.cached), ends(&self.issuer))
    }

    /// The rights this session has now, for what waits in its name; `None`
    /// on a node without users. `now_ms` tells when they end.
    #[must_use]
    pub fn standing(&self, now_ms: fn() -> i64) -> Option<Standing> {
        Some(Standing {
            own: Arc::clone(self.cached.as_ref()?),
            issuer: self.issuer.clone(),
            now_ms,
        })
    }

    /// Keeps what `rights` allow.
    pub(super) fn hold(&mut self, rights: Rights<'_>) {
        self.cached = Some(Arc::clone(rights.own));
        self.issuer = rights.issuer.map(Arc::clone);
    }

    /// How long until this session ends with its user (ADR-062), none once
    /// it did; `None` for a user who does not expire. A connection that did
    /// not sign in stays when `default` expires: it may do nothing then but
    /// sign in. The clock is read only for a user who expires.
    ///
    /// ```
    /// use wf_application::authorization::Session;
    ///
    /// // The user a connection starts as has no end.
    /// assert_eq!(Session::default().left(|| 1_000), None);
    /// ```
    pub fn left(&self, now_ms: impl FnOnce() -> u64) -> Option<Duration> {
        self.user.as_ref()?;
        let at = self.expires_at_ms()?;
        Some(Duration::from_millis(at.saturating_sub(now_ms())))
    }
}

/// The rights a claim waits with (ADR-062): the caller's, and its issuer's
/// for a temporary login, as they were when it began.
#[derive(Clone, Debug)]
pub struct Standing {
    own: Arc<CompiledUser>,
    issuer: Option<Arc<CompiledUser>>,
    /// The server's clock, read only for a user who expires.
    now_ms: fn() -> i64,
}

impl Standing {
    /// Whether they are not what they were: the user was changed or removed,
    /// or its issuer's rights were, or either's time is up. A login that is
    /// renewed keeps its rights, and so do the logins of an issuer with a
    /// new password.
    #[must_use]
    pub fn over(&self) -> bool {
        let issuer = self.issuer.as_deref();
        self.own.over(self.now_ms) || issuer.is_some_and(|user| user.rights_over(self.now_ms))
    }
}

/// What signing in as a user takes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Credential {
    /// Unknown, off or expired: no password signs in.
    Refused,
    /// No password (Elixir's `nopass`): any signs in.
    Open(Session),
    /// The password this hash was made from.
    Hash(String, Session),
    /// The secret of a temporary login, kept as this digest (ADR-062):
    /// [`secret::matches`](super::secret::matches) tells.
    Digest(String, Session),
}
