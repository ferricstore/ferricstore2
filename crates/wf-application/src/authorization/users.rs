//! The node's users as every connection reads them (ADR-030): shard 0
//! keeps the catalog and puts each change here once it is stored, on a
//! leader and on followers alike. Each user's credentials (password, on or
//! off, expiry) carry a revision, so a session made against them ends once
//! they change, while a permission change applies to its next command. A
//! count of changes, read without the lock, tells a connection nothing
//! changed, and lets a node that never stored a user skip the lock.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{OnceLock, PoisonError, RwLock, RwLockReadGuard};

use super::pattern::KeyRules;
use super::session::{Credential, Session};
use super::user::User;

/// A user and the revision of its credentials.
#[derive(Debug)]
struct Kept {
    user: User,
    revision: u64,
}

/// The users and the last revision given.
#[derive(Debug, Default)]
struct Catalog {
    users: BTreeMap<Vec<u8>, Kept>,
    revisions: u64,
}

/// The `default` user before any change, at revision 0.
static DEFAULT: User = User::default_user();

impl Catalog {
    /// User `name` and its revision; `default` is the default user until
    /// changed.
    fn kept(&self, name: &[u8]) -> Option<(&User, u64)> {
        match self.users.get(name) {
            Some(kept) => Some((&kept.user, kept.revision)),
            None => (name == b"default").then_some((&DEFAULT, 0)),
        }
    }

    /// The revision `user` takes as `name`: the one it has while its
    /// credentials stay, a new one otherwise.
    fn revision(&mut self, name: &[u8], user: &User) -> u64 {
        let kept = self
            .kept(name)
            .filter(|(kept, _)| kept.same_credentials(user))
            .map(|(_, revision)| revision);
        kept.unwrap_or_else(|| {
            self.revisions = self.revisions.saturating_add(1);
            self.revisions
        })
    }

    /// Whether connections opening now must authenticate: some enabled
    /// user has a password, as Elixir's `has_configured_users?`.
    fn auth_required(&self) -> bool {
        self.users
            .values()
            .any(|kept| kept.user.enabled() && kept.user.password().is_some())
    }
}

/// What runs after every change: a node saving the users' file.
struct Hook(Box<dyn Fn() + Send + Sync>);

impl fmt::Debug for Hook {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Hook")
    }
}

/// The node-wide view of the users.
#[derive(Debug)]
pub struct Users {
    catalog: RwLock<Catalog>,
    /// Changes made, counted under the write lock; 0 while none was.
    changes: AtomicU64,
    /// True while no custom users (including overrides of `default`) exist in
    /// `catalog`, allowing implicit `default` sessions to skip `catalog.read()`
    /// even after startup or snapshot `replace([])`.
    open_default: AtomicBool,
    hook: OnceLock<Hook>,
}

impl Default for Users {
    fn default() -> Self {
        Self {
            catalog: RwLock::default(),
            changes: AtomicU64::new(0),
            open_default: AtomicBool::new(true),
            hook: OnceLock::new(),
        }
    }
}

impl Users {
    fn read(&self) -> RwLockReadGuard<'_, Catalog> {
        self.catalog.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Monotonic count of mutations made to the user catalog; advances on
    /// every [`Self::put`] and [`Self::replace`].
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.changes.load(Ordering::Acquire)
    }

    /// Runs `hook` after every later change, once its lock is let go (a
    /// node saving the users' file, Elixir's auto-save); a second is
    /// ignored.
    pub fn on_change(&self, hook: Box<dyn Fn() + Send + Sync>) {
        // A view keeps its first hook.
        let _kept = self.hook.set(Hook(hook));
    }

    fn changed(&self) {
        if let Some(Hook(hook)) = self.hook.get() {
            hook();
        }
    }

    /// Keeps `user` under `name`, or removes `name` for `None`.
    pub fn put(&self, name: &[u8], user: Option<User>) {
        let mut catalog = self.catalog.write().unwrap_or_else(PoisonError::into_inner);
        match user {
            Some(user) => {
                let revision = catalog.revision(name, &user);
                catalog.users.insert(name.to_vec(), Kept { user, revision });
            }
            None => {
                catalog.users.remove(name);
            }
        }
        self.open_default
            .store(catalog.users.is_empty(), Ordering::Release);
        self.changes.fetch_add(1, Ordering::AcqRel);
        drop(catalog);
        self.changed();
    }

    /// Keeps exactly `users`, as a snapshot install leaves them; a user
    /// whose credentials stay keeps its sessions.
    pub fn replace(&self, users: impl IntoIterator<Item = (Vec<u8>, User)>) {
        let mut catalog = self.catalog.write().unwrap_or_else(PoisonError::into_inner);
        let mut fresh = BTreeMap::new();
        for (name, user) in users {
            let revision = catalog.revision(&name, &user);
            fresh.insert(name, Kept { user, revision });
        }
        catalog.users = fresh;
        self.open_default
            .store(catalog.users.is_empty(), Ordering::Release);
        self.changes.fetch_add(1, Ordering::AcqRel);
        drop(catalog);
        self.changed();
    }

    /// The user `name`; `default` is the default user until changed.
    #[must_use]
    pub fn get(&self, name: &[u8]) -> Option<User> {
        self.read().kept(name).map(|(user, _)| user.clone())
    }

    /// Every user, `default` among them, by name.
    #[must_use]
    pub fn all(&self) -> Vec<(Vec<u8>, User)> {
        let catalog = self.read();
        let mut all: Vec<(Vec<u8>, User)> = catalog
            .users
            .iter()
            .map(|(name, kept)| (name.clone(), kept.user.clone()))
            .collect();
        if !catalog.users.contains_key(b"default".as_slice()) {
            all.push((b"default".to_vec(), User::default_user()));
        }
        all.sort_by(|left, right| left.0.cmp(&right.0));
        all
    }

    /// Every user's name, `default` among them.
    #[must_use]
    pub fn names(&self) -> Vec<Vec<u8>> {
        let catalog = self.read();
        let mut names: Vec<Vec<u8>> = catalog.users.keys().cloned().collect();
        if !catalog.users.contains_key(b"default".as_slice()) {
            names.push(b"default".to_vec());
        }
        names.sort();
        names
    }

    /// A new connection's session: `default`, asked to authenticate once
    /// some enabled user has a password.
    #[must_use]
    pub fn open(&self) -> Session {
        let catalog = self.read();
        Session {
            user: None,
            revision: catalog.kept(b"default").map_or(0, |(_, revision)| revision),
            seen: self.changes.load(Ordering::Acquire),
            auth_required: catalog.auth_required(),
        }
    }

    /// What signing in as `name` at `now_ms` takes, and the session it
    /// makes.
    #[must_use]
    pub fn credential(&self, name: &[u8], now_ms: u64) -> Credential {
        let catalog = self.read();
        let Some((user, revision)) = catalog.kept(name).filter(|(user, _)| user.active(now_ms))
        else {
            return Credential::Refused;
        };
        let session = Session {
            user: Some(name.to_vec()),
            revision,
            seen: self.changes.load(Ordering::Acquire),
            auth_required: false,
        };
        match user.password() {
            None => Credential::Open(session),
            Some(hash) => Credential::Hash(hash.to_owned(), session),
        }
    }

    /// Whether `session` still holds, noting the changes it has now seen:
    /// false once its user's credentials changed or the user was removed.
    /// Without a change since, it answers without the lock.
    pub fn current(&self, session: &mut Session) -> bool {
        if self.changes.load(Ordering::Acquire) == session.seen {
            return true;
        }
        let catalog = self.read();
        let current = catalog
            .kept(session.user())
            .is_some_and(|(_, revision)| revision == session.revision);
        if current {
            session.seen = self.changes.load(Ordering::Acquire);
        }
        current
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
    /// Whether `session` may run `command` at `now_ms`, read under the
    /// view's lock without copying a user. A node that never stored a user
    /// answers without the lock: `default` runs everything.
    ///
    /// # Errors
    /// [`Refusal::NoAuth`] before authentication when the connection had
    /// to authenticate, or once the session's credentials changed;
    /// [`Refusal::NoPerm`] for a user unknown, off, expired, or without the
    /// command; its keys are checked once the command is read
    /// ([`Users::key_rules`]).
    pub fn check(&self, session: &Session, command: &str, now_ms: u64) -> Result<(), Refusal> {
        if session.auth_pending() {
            return Err(Refusal::NoAuth);
        }
        if self.open_default.load(Ordering::Acquire) && session.is_open_default() {
            return Ok(());
        }
        let catalog = self.read();
        let name = session.user();
        let found = catalog.kept(name);
        if found.is_some_and(|(_, revision)| revision != session.revision) {
            return Err(Refusal::NoAuth);
        }
        let Some((found, _)) = found else {
            let shown = String::from_utf8_lossy(name);
            return Err(Refusal::NoPerm(format!(
                "NOPERM user '{shown}' does not exist"
            )));
        };
        if !found.active(now_ms) {
            let shown = String::from_utf8_lossy(name);
            return Err(Refusal::NoPerm(format!(
                "NOPERM user '{shown}' is disabled or expired"
            )));
        }
        if !found.allows(command) {
            return Err(Refusal::NoPerm(format!(
                "NOPERM this user has no permissions to run the '{}' command",
                command.to_ascii_lowercase()
            )));
        }
        Ok(())
    }

    /// The keys `session`'s user may touch (ADR-030 step 3): every key on a
    /// node that never stored a user, none for a user no longer kept.
    pub fn key_rules(&self, session: &Session) -> KeyRules {
        if self.open_default.load(Ordering::Acquire) && session.is_open_default() {
            return KeyRules::All;
        }
        self.read()
            .kept(session.user())
            .map_or_else(KeyRules::none, |(user, _)| user.key_rules())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generation_advances_monotonically_on_mutations() {
        let users = Users::default();
        assert_eq!(users.generation(), 0);
        users.put(b"alice", Some(User::default_user()));
        assert_eq!(users.generation(), 1);
        users.put(b"alice", None);
        assert_eq!(users.generation(), 2);
        users.replace(vec![(b"bob".to_vec(), User::default_user())]);
        assert_eq!(users.generation(), 3);
    }

    #[test]
    fn open_default_fast_path_tracks_empty_catalog_and_refuses_stale_sessions() -> Result<(), String>
    {
        let users = Users::default();
        assert!(users.open_default.load(Ordering::Acquire));

        // Startup `replace([])` advances generation while preserving open_default.
        users.replace(Vec::<(Vec<u8>, User)>::new());
        assert_eq!(users.generation(), 1);
        assert!(users.open_default.load(Ordering::Acquire));
        let default_session = users.open();
        assert_eq!(users.check(&default_session, "FLOW.GET", 0), Ok(()));
        assert_eq!(users.key_rules(&default_session), KeyRules::All);

        // Adding a user disables open_default; removing or clearing restores it
        // while still rejecting a session authenticated as a removed user.
        users.put(b"alice", Some(User::default_user()));
        assert!(!users.open_default.load(Ordering::Acquire));
        let Credential::Open(alice_session) = users.credential(b"alice", 0) else {
            return Err("expected open credential for alice".to_owned());
        };
        assert_eq!(users.check(&alice_session, "FLOW.GET", 0), Ok(()));

        users.replace(Vec::<(Vec<u8>, User)>::new());
        assert!(users.open_default.load(Ordering::Acquire));
        assert!(matches!(
            users.check(&alice_session, "FLOW.GET", 0),
            Err(Refusal::NoPerm(_))
        ));
        assert_eq!(users.key_rules(&alice_session), KeyRules::none());

        // A stale revision on `default` is still refused with NoAuth.
        let stale_default = Session {
            user: None,
            revision: 1,
            seen: 0,
            auth_required: false,
        };
        assert_eq!(
            users.check(&stale_default, "FLOW.GET", 0),
            Err(Refusal::NoAuth)
        );
        Ok(())
    }
}
