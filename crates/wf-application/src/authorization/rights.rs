//! What a session may do: what its user may, and for a temporary login what
//! its issuer may as well (ADR-062). Both are asked at every command, so a
//! right taken from the issuer is gone from its logins.

use std::sync::Arc;

use super::compiled::CompiledUser;
use super::rules::{ISSUE, RENEW};
use super::session::Session;
use super::touched::{self, Touched};
use super::users::Refusal;

/// A user and, for a temporary login, its issuer.
#[derive(Clone, Copy, Debug)]
pub(super) struct Rights<'a> {
    pub(super) own: &'a Arc<CompiledUser>,
    pub(super) issuer: Option<&'a Arc<CompiledUser>>,
}

/// The earlier of two ends.
pub(super) fn earlier(one: Option<u64>, other: Option<u64>) -> Option<u64> {
    match (one, other) {
        (Some(one), Some(other)) => Some(one.min(other)),
        (one, other) => one.or(other),
    }
}

impl<'a> Rights<'a> {
    /// The user, then its issuer.
    pub(super) fn each(self) -> impl Iterator<Item = &'a CompiledUser> {
        std::iter::once(self.own)
            .chain(self.issuer)
            .map(Arc::as_ref)
    }

    /// Whether both are on.
    pub(super) fn enabled(self) -> bool {
        self.each().all(CompiledUser::enabled)
    }

    /// Whether both are on and neither expired. The clock is read only for
    /// one who expires.
    pub(super) fn active(self, now_ms: impl FnOnce() -> u64) -> bool {
        let issuer = self.issuer.and_then(|issuer| issuer.expires_at_ms());
        self.enabled() && earlier(self.own.expires_at_ms(), issuer).is_none_or(|at| now_ms() < at)
    }

    /// Whether `session`, which signed in as this user, may run `command`.
    pub(super) fn check(
        self,
        session: &Session,
        command: &str,
        now_ms: impl FnOnce() -> u64,
    ) -> Result<(), Refusal> {
        if self.own.revision != session.revision {
            return Err(Refusal::NoAuth);
        }
        if !self.active(now_ms) {
            let shown = String::from_utf8_lossy(session.user());
            return Err(Refusal::NoPerm(format!(
                "NOPERM user '{shown}' is disabled or expired"
            )));
        }
        if !self.each().all(|user| user.allows(command)) {
            // A user is told the right to ask for: no rule names the other.
            let lacks = match self.issuer {
                None if command == RENEW => ISSUE,
                _ => command,
            };
            return Err(Refusal::NoPerm(format!(
                "NOPERM this user has no permissions to run the '{}' command",
                lacks.to_ascii_lowercase()
            )));
        }
        if !self.own.user().types().is_empty() && !touched::tells_types(command) {
            return Err(Refusal::untyped(command));
        }
        Ok(())
    }

    /// Whether the user may run `command` on what it `touched`.
    pub(super) fn check_touched(self, command: &str, touched: &dyn Touched) -> Result<(), Refusal> {
        self.each()
            .try_for_each(|user| user.check_touched(command, touched))
    }
}
