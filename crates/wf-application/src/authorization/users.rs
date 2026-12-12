//! The node's users as every connection reads them (ADR-030): shard 0 keeps
//! the catalog and puts each change here once stored. A lock-free change
//! counter lets open-default and cached authenticated sessions skip
//! `catalog.read()` completely.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, PoisonError, RwLock, RwLockReadGuard};

use super::KeyVisit;
use super::compiled::CompiledUser;
use super::pattern::KeyRules;
use super::session::{Credential, Session};
use super::user::User;

static NEXT_USERS_ID: AtomicU64 = AtomicU64::new(1);

/// A user's precompiled fast view and credential revision.
#[derive(Debug)]
struct Kept {
    compiled: Arc<CompiledUser>,
    revision: u64,
}

impl Kept {
    fn new(users_id: u64, revision: u64, user: User) -> Self {
        Self {
            compiled: Arc::new(CompiledUser::new(users_id, revision, user)),
            revision,
        }
    }

    fn user(&self) -> &User {
        self.compiled.user()
    }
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
    fn kept(&self, name: &[u8]) -> Option<(&User, u64)> {
        match self.users.get(name) {
            Some(kept) => Some((kept.user(), kept.revision)),
            None => (name == b"default").then_some((&DEFAULT, 0)),
        }
    }

    fn kept_compiled<'a>(
        &'a self,
        name: &[u8],
        default: &'a OnceLock<Arc<CompiledUser>>,
        users_id: u64,
    ) -> Option<(&'a User, &'a Arc<CompiledUser>, u64)> {
        match self.users.get(name) {
            Some(kept) => Some((kept.user(), &kept.compiled, kept.revision)),
            None => (name == b"default").then(|| {
                let compiled = default
                    .get_or_init(|| Arc::new(CompiledUser::new(users_id, 0, User::default_user())));
                (&DEFAULT, compiled, 0)
            }),
        }
    }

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

    fn auth_required(&self) -> bool {
        self.users
            .values()
            .any(|kept| kept.user().enabled() && kept.user().password().is_some())
    }
}

/// What runs after every change: a node saving the users' file.
struct Hook(Box<dyn Fn() + Send + Sync>);

impl fmt::Debug for Hook {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Hook")
    }
}

/// Hot read-mostly atomics isolated on their own 64-byte cache line away from
/// `catalog: RwLock<Catalog>`.
#[repr(align(64))]
#[derive(Debug)]
struct HotMeta {
    id: u64,
    changes: AtomicU64,
    open_default: AtomicBool,
}

/// The node-wide view of the users.
#[derive(Debug)]
pub struct Users {
    hot: HotMeta,
    catalog: RwLock<Catalog>,
    default_compiled: OnceLock<Arc<CompiledUser>>,
    hook: OnceLock<Hook>,
}

impl Default for Users {
    fn default() -> Self {
        Self {
            hot: HotMeta {
                id: NEXT_USERS_ID.fetch_add(1, Ordering::Relaxed),
                changes: AtomicU64::new(0),
                open_default: AtomicBool::new(true),
            },
            catalog: RwLock::default(),
            default_compiled: OnceLock::new(),
            hook: OnceLock::new(),
        }
    }
}

impl Users {
    fn read(&self) -> RwLockReadGuard<'_, Catalog> {
        self.catalog.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn fresh_cached<'a>(&self, session: &'a Session) -> Option<&'a CompiledUser> {
        let compiled = session.cached.as_deref()?;
        (compiled.users_id == self.hot.id
            && self.hot.changes.load(Ordering::Acquire) == session.seen)
            .then_some(compiled)
    }

    /// Monotonic count of mutations made to the user catalog.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.hot.changes.load(Ordering::Acquire)
    }

    /// Runs `hook` after every later change; a second is ignored.
    pub fn on_change(&self, hook: Box<dyn Fn() + Send + Sync>) {
        let _kept = self.hook.set(Hook(hook));
    }

    fn changed(&self) {
        if let Some(Hook(hook)) = self.hook.get() {
            hook();
        }
    }

    fn finish_mutation(&self, empty: bool) {
        self.hot.open_default.store(empty, Ordering::Release);
        self.hot.changes.fetch_add(1, Ordering::AcqRel);
    }

    /// Keeps `user` under `name`, or removes `name` for `None`.
    pub fn put(&self, name: &[u8], user: Option<User>) {
        let mut catalog = self.catalog.write().unwrap_or_else(PoisonError::into_inner);
        match user {
            Some(user) => {
                let revision = catalog.revision(name, &user);
                catalog
                    .users
                    .insert(name.to_vec(), Kept::new(self.hot.id, revision, user));
            }
            None => {
                catalog.users.remove(name);
            }
        }
        self.finish_mutation(catalog.users.is_empty());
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
            fresh.insert(name, Kept::new(self.hot.id, revision, user));
        }
        catalog.users = fresh;
        self.finish_mutation(catalog.users.is_empty());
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
            .map(|(name, kept)| (name.clone(), kept.user().clone()))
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
        let kept = catalog.kept_compiled(b"default", &self.default_compiled, self.hot.id);
        let (revision, cached) = kept.map_or((0, None), |(_, compiled, revision)| {
            (revision, Some(Arc::clone(compiled)))
        });
        Session {
            user: None,
            revision,
            seen: self.hot.changes.load(Ordering::Acquire),
            auth_required: catalog.auth_required(),
            cached,
        }
    }

    /// What signing in as `name` at `now_ms` takes, and the session it
    /// makes.
    #[must_use]
    pub fn credential(&self, name: &[u8], now_ms: u64) -> Credential {
        let catalog = self.read();
        let Some((user, compiled, revision)) = catalog
            .kept_compiled(name, &self.default_compiled, self.hot.id)
            .filter(|(user, _, _)| user.active(now_ms))
        else {
            return Credential::Refused;
        };
        let session = Session {
            user: Some(name.to_vec()),
            revision,
            seen: self.hot.changes.load(Ordering::Acquire),
            auth_required: false,
            cached: Some(Arc::clone(compiled)),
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
        if self.hot.changes.load(Ordering::Acquire) == session.seen {
            return true;
        }
        let catalog = self.read();
        let kept = catalog
            .kept_compiled(session.user(), &self.default_compiled, self.hot.id)
            .filter(|(_, _, revision)| *revision == session.revision);
        let Some((_, compiled, _)) = kept else {
            session.cached = None;
            return false;
        };
        session.cached = Some(Arc::clone(compiled));
        session.seen = self.hot.changes.load(Ordering::Acquire);
        true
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

#[cfg(test)]
mod tests;
