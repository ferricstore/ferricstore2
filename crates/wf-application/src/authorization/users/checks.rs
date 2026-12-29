//! What a session may do, as the node's users stand.

use std::sync::atomic::Ordering;
use std::time::Duration;

use super::super::KeyVisit;
use super::super::pattern::KeyRules;
use super::super::session::Session;
use super::Users;

impl Users {
    /// Whether `session` still holds, as [`Self::current`] says, and its
    /// user did not expire (ADR-062). The clock is read only for a user who
    /// expires.
    pub fn current_with_clock(&self, session: &mut Session, now_ms: impl FnOnce() -> u64) -> bool {
        self.current(session) && session.left(now_ms) != Some(Duration::ZERO)
    }
}

/// Why a command is refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// The connection must authenticate first: `NOAUTH`.
    NoAuth,
    /// The user may not: `NOPERM`, in Elixir's words.
    NoPerm(String),
}

impl Users {
    fn is_open_default_session(&self, session: &Session) -> bool {
        self.hot.open_default.load(Ordering::Acquire) && session.is_open_default()
    }

    /// Whether `session` may run `command` at `now_ms`.
    ///
    /// # Errors
    /// [`Refusal::NoAuth`] or [`Refusal::NoPerm`].
    pub fn check(&self, session: &Session, command: &str, now_ms: u64) -> Result<(), Refusal> {
        self.check_with_clock(session, command, || now_ms)
    }

    /// Whether `session` may run `command`, invoking `now_ms` lazily only when
    /// the matched user actually carries an expiry timestamp.
    ///
    /// # Errors
    /// [`Refusal::NoAuth`] or [`Refusal::NoPerm`].
    pub fn check_with_clock(
        &self,
        session: &Session,
        command: &str,
        now_ms: impl FnOnce() -> u64,
    ) -> Result<(), Refusal> {
        if session.auth_pending() {
            return Err(Refusal::NoAuth);
        }
        if self.is_open_default_session(session) {
            return Ok(());
        }
        if let Some(compiled) = self.fresh_cached(session) {
            return compiled.check(session, command, now_ms);
        }
        let catalog = self.read();
        let name = session.user();
        let Some((_, compiled, _)) =
            catalog.kept_compiled(name, &self.default_compiled, self.hot.id)
        else {
            let shown = String::from_utf8_lossy(name);
            return Err(Refusal::NoPerm(format!(
                "NOPERM user '{shown}' does not exist"
            )));
        };
        compiled.check(session, command, now_ms)
    }

    /// The keys `session`'s user may touch (ADR-030 step 3): every key on a
    /// node that never stored a user, none for a user no longer kept.
    pub fn key_rules(&self, session: &Session) -> KeyRules {
        if self.is_open_default_session(session) {
            return KeyRules::All;
        }
        if let Some(compiled) = self.fresh_cached(session) {
            return compiled.key_rules();
        }
        self.read()
            .kept(session.user())
            .map_or_else(KeyRules::none, |(user, _)| user.key_rules())
    }

    /// Zero-allocation streaming key check against `session`'s rules.
    ///
    /// # Errors
    /// `NOPERM` for a key outside the user's patterns.
    pub fn check_keys_visit(
        &self,
        session: &Session,
        command: &str,
        visit: KeyVisit<'_>,
    ) -> Result<(), Refusal> {
        if self.is_open_default_session(session) {
            return Ok(());
        }
        if let Some(compiled) = self.fresh_cached(session) {
            return compiled.check_keys_visit(command, visit);
        }
        let catalog = self.read();
        let Some((_, compiled, _)) =
            catalog.kept_compiled(session.user(), &self.default_compiled, self.hot.id)
        else {
            return KeyRules::none().check_visit(command, visit);
        };
        compiled.check_keys_visit(command, visit)
    }
}
