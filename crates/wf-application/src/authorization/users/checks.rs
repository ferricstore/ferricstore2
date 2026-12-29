//! What a session may do, as the node's users stand.

use std::sync::atomic::Ordering;
use std::time::Duration;

use super::super::reader::Reader;
use super::super::session::Session;
use super::super::touched::Touched;
use super::Users;
use crate::commands::flow::FlowCommand;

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

impl Refusal {
    /// A login of some types ran a command that does not tell the type of
    /// what it acts on (ADR-062).
    pub(in super::super) fn untyped(command: &str) -> Self {
        Self::NoPerm(format!(
            "NOPERM this login is limited to some Flow types, and '{}' names none and holds no \
             lease",
            command.to_ascii_lowercase()
        ))
    }
}

/// Why nothing is allowed to a user who is gone.
fn gone(session: &Session) -> Refusal {
    let shown = String::from_utf8_lossy(session.user());
    Refusal::NoPerm(format!("NOPERM user '{shown}' does not exist"))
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
        if let Some(rights) = self.fresh_cached(session) {
            return rights.check(session, command, now_ms);
        }
        self.read()
            .rights(session.user(), self)
            .ok_or_else(|| gone(session))?
            .check(session, command, now_ms)
    }

    /// Whether `session` may run `command` on what it `touched`: each key
    /// (ADR-030 step 3) and, for a login of some types, each Flow (ADR-062).
    ///
    /// # Errors
    /// `NOPERM` for a key or a type outside the user's rules.
    pub fn check_touched(
        &self,
        session: &Session,
        command: &str,
        touched: &dyn Touched,
    ) -> Result<(), Refusal> {
        if self.is_open_default_session(session) {
            return Ok(());
        }
        if let Some(rights) = self.fresh_cached(session) {
            return rights.check_touched(command, touched);
        }
        self.read()
            .rights(session.user(), self)
            .ok_or_else(|| gone(session))?
            .check_touched(command, touched)
    }
}

impl Users {
    /// What `session` may read, for a shard to ask; none when it reads
    /// everything or is gone.
    #[must_use]
    pub fn reader(&self, session: &Session) -> Option<Reader> {
        if self.is_open_default_session(session) {
            return None;
        }
        if let Some(rights) = self.fresh_cached(session) {
            return Reader::of(rights);
        }
        Reader::of(self.read().rights(session.user(), self)?)
    }

    /// As [`Self::check_touched`], for a Flow command about to run: a read
    /// that only the shard can check takes the caller's rights along.
    ///
    /// # Errors
    /// `NOPERM` for a key or a type outside the user's rules.
    pub fn check_flow(
        &self,
        session: &Session,
        name: &str,
        command: &mut FlowCommand,
    ) -> Result<(), Refusal> {
        Reader::carry(command, || self.reader(session));
        self.check_touched(session, name, command)
    }
}
