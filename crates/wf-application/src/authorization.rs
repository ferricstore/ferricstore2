//! Users and what they may run (ADR-030), as Elixir's ACL
//! (`FerricstoreServer.Acl`) keeps them: a user is on or off, has one
//! password hash or none, may run all commands or a set of them less
//! explicit denials, by name and by Elixir's categories, and has all keys
//! or those its patterns take (step 3: `~`, `%R~` and `%W~` globs, each
//! Flow command checked against the partitions or ids it touches). Rules
//! apply in order, as `ACL SETUSER` gives them.

pub mod attempts;
pub mod base64url;
mod categories;
mod compiled;
pub mod file;
pub mod issued;
pub mod keys;
mod pattern;
mod reader;
mod rights;
mod rules;
pub mod secret;
mod session;
mod signed_in;
pub mod touched;
mod user;
mod users;

#[cfg(test)]
mod tests;

pub use pattern::{Grant, KeyPattern, KeyRules, MAX_PATTERN_BYTES, MAX_PATTERNS};
pub use reader::Reader;
pub use rules::{Rule, parse_rule};
pub use session::{Credential, Session, Standing};
pub use signed_in::SignedIn;
pub use user::{Renewals, User};
pub use users::{Refusal, Users};

/// Callback invoked for each key visited during a zero-allocation ACL check.
pub type KeyEmit<'a> = &'a mut dyn FnMut(&[u8]) -> Result<(), Refusal>;
/// Streaming visitor yielding every key touched by a command.
pub type KeyVisit<'a> = &'a mut dyn FnMut(KeyEmit<'_>) -> Result<(), Refusal>;

use crate::commands::flow::{FlowCommand, Term};
use crate::commands::queue::{Reply, ServiceError};

use touched::Touched;

/// What a transport asks of the node's users (ADR-030). Without users
/// (the defaults) no connection authenticates and `default` may run
/// everything.
pub trait AccessService: Send + Sync {
    /// A new connection's session.
    fn session(&self) -> Session {
        Session::default()
    }

    /// Whether `session` still holds; the connection closes once it does
    /// not, as Elixir closes a session whose user changed.
    fn current(&self, _session: &mut Session) -> bool {
        true
    }

    /// Monotonic generation of the node's user catalog when available;
    /// advances whenever user credentials or membership change so transports
    /// can wake idle connections on change instead of polling per connection.
    fn auth_generation(&self) -> Option<u64> {
        None
    }

    /// The user `name` as the node keeps it now.
    fn user(&self, name: &[u8]) -> Option<User> {
        (name == b"default").then(User::default_user)
    }

    /// Whether `session` may run `command`.
    ///
    /// # Errors
    /// Why not: authentication first, or no permission.
    fn check(&self, _session: &Session, _command: &str) -> Result<(), Refusal> {
        Ok(())
    }

    /// Whether `session`'s user may run `command` on what it `touched`: each
    /// key within its patterns (ADR-030 step 3), each Flow of a type it may
    /// name (ADR-062). A transport asks once it read the command; without
    /// users everything is allowed.
    ///
    /// # Errors
    /// `NOPERM` for a key or a type outside the user's rules.
    fn check_touched(
        &self,
        _session: &Session,
        _command: &str,
        _touched: &dyn Touched,
    ) -> Result<(), Refusal> {
        Ok(())
    }

    /// As [`Self::check_touched`], for a Flow command about to run: a read
    /// that only the shard can check takes the caller's rights along
    /// ([`Reader`], ADR-062), and is refused to a limited caller without.
    ///
    /// # Errors
    /// `NOPERM` for a key or a type outside the user's rules.
    fn check_flow(
        &self,
        session: &Session,
        name: &str,
        command: &mut FlowCommand,
    ) -> Result<(), Refusal> {
        self.check_touched(session, name, command)
    }

    /// Whether the node knows if a new connection must sign in. A group's
    /// member does not from its start until it caught up with its group
    /// (ADR-063); a transport then opens none before
    /// [`Self::when_users_known`] answers.
    fn users_known(&self) -> bool {
        true
    }

    /// Calls `done` once the node knows its users, or with an error when it
    /// cannot find out now.
    fn when_users_known(&self, done: Reply<()>) {
        done(Ok(()));
    }

    /// Signs in as `name` with `password`: the session when it is an
    /// active user's password, or the user has none.
    fn authenticate(&self, _name: &[u8], password: Vec<u8>, reply: Reply<Option<Session>>) {
        drop(password);
        reply(Ok(None));
    }

    /// Where every transport counts sign-in attempts (ADR-038): the
    /// node's one limiter, so an attempt on one port counts on the
    /// others. A service without one leaves each transport its own.
    fn attempts(&self) -> Option<std::sync::Arc<attempts::Limiter>> {
        None
    }

    /// Runs `ACL` with `args` (the subcommand first) for `caller`.
    fn acl(&self, caller: &SignedIn, args: Vec<Vec<u8>>, reply: Reply<Term>) {
        drop((caller, args));
        reply(Err(ServiceError::rejected(
            "ERR unknown command 'ACL'".to_owned(),
        )));
    }
}

/// The category names, lower case, as `ACL CAT` lists them: Elixir's, and
/// `worker` (ADR-062).
#[must_use]
pub fn category_names() -> Vec<String> {
    let mut names: Vec<String> = categories::CATEGORIES
        .iter()
        .chain(std::iter::once(&categories::WORKER))
        .map(|(name, _)| name.to_ascii_lowercase())
        .chain(std::iter::once("all".to_owned()))
        .collect();
    names.sort();
    names
}
