//! The node's users as every connection reads them (ADR-030): shard 0 keeps
//! the catalog and puts each change here once stored. A lock-free change
//! counter lets open-default and cached authenticated sessions skip
//! `catalog.read()` completely.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, PoisonError, RwLock, RwLockReadGuard};

use super::compiled::CompiledUser;
use super::issued::Logins;
use super::rights::Rights;
use super::session::{Credential, Session};
use super::user::User;
use crate::commands::queue::Cancellation;

mod checks;
mod known;
mod logins;

pub use checks::Refusal;

static NEXT_USERS_ID: AtomicU64 = AtomicU64::new(1);

/// The users, the temporary logins (ADR-062) and the last revision given.
#[derive(Debug)]
struct Catalog {
    users: BTreeMap<Vec<u8>, Arc<CompiledUser>>,
    logins: Logins,
    revisions: u64,
    /// The `default` user before any change, at revision 0.
    unchanged: Arc<CompiledUser>,
}

fn unchanged_default(users_id: u64) -> Arc<CompiledUser> {
    Arc::new(CompiledUser::new(users_id, 0, User::default_user()))
}

impl Catalog {
    /// The user `name` that was not issued; `default` is the default user
    /// until changed.
    fn user(&self, name: &[u8]) -> Option<&Arc<CompiledUser>> {
        match self.users.get(name) {
            Some(kept) => Some(kept),
            None => (name == b"default").then_some(&self.unchanged),
        }
    }

    /// What `name` may do; none for a login whose issuer is gone.
    fn rights(&self, name: &[u8]) -> Option<Rights<'_>> {
        if let Some(own) = self.user(name) {
            return Some(Rights { own, issuer: None });
        }
        let own = self.logins.get(name)?;
        let issuer = self.user(own.user().issuer()?)?;
        Some(Rights {
            own,
            issuer: Some(issuer),
        })
    }

    /// `user` as the view keeps it: what it had for a user who did not
    /// change or a login that was renewed, else under the revision it had
    /// while its credentials stay. What waits in the name of a user who
    /// changed is told.
    fn compiled(&mut self, name: &[u8], user: User) -> Arc<CompiledUser> {
        let id = self.unchanged.users_id;
        let had = self.user(name).or_else(|| self.logins.get(name)).cloned();
        let Some(had) = had else {
            return Arc::new(CompiledUser::new(id, self.next_revision(), user));
        };
        if *had.user() == user {
            return had;
        }
        let same = had.user().same_credentials(&user);
        if same && had.user().issuer().is_some() {
            return Arc::new(had.renewed(user));
        }
        let revision = if same {
            had.revision
        } else {
            self.next_revision()
        };
        let changed = Arc::new(had.changed(revision, user));
        if Arc::ptr_eq(&had, &self.unchanged) {
            // What waits as it from here on is another's.
            self.unchanged = unchanged_default(id);
        }
        changed
    }

    fn next_revision(&mut self) -> u64 {
        self.revisions = self.revisions.saturating_add(1);
        self.revisions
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
    /// Whether there may be users who are not here yet (ADR-063).
    partial: AtomicBool,
}

/// The node-wide view of the users.
#[derive(Debug)]
pub struct Users {
    hot: HotMeta,
    catalog: RwLock<Catalog>,
    hook: OnceLock<Hook>,
}

impl Default for Users {
    fn default() -> Self {
        let id = NEXT_USERS_ID.fetch_add(1, Ordering::Relaxed);
        Self {
            hot: HotMeta {
                id,
                changes: AtomicU64::new(0),
                open_default: AtomicBool::new(true),
                partial: AtomicBool::new(false),
            },
            catalog: RwLock::new(Catalog {
                users: BTreeMap::new(),
                logins: Logins::default(),
                revisions: 0,
                unchanged: unchanged_default(id),
            }),
            hook: OnceLock::new(),
        }
    }
}

impl Users {
    fn read(&self) -> RwLockReadGuard<'_, Catalog> {
        self.catalog.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn fresh_cached<'a>(&self, session: &'a Session) -> Option<Rights<'a>> {
        let own = session.cached.as_ref()?;
        (own.users_id == self.hot.id && self.hot.changes.load(Ordering::Acquire) == session.seen)
            .then_some(Rights {
                own,
                issuer: session.issuer.as_ref(),
            })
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
        // What waits in the name of who changed ends.
        Cancellation::look_again();
    }

    /// Keeps `user` under `name`, or removes `name` for `None`.
    pub fn put(&self, name: &[u8], user: Option<User>) {
        self.put_at(name, user, || 0);
    }

    /// Keeps exactly `users`, as a snapshot install leaves them; a user
    /// whose credentials stay keeps its sessions.
    pub fn replace(&self, users: impl IntoIterator<Item = (Vec<u8>, User)>) {
        let mut catalog = self.catalog.write().unwrap_or_else(PoisonError::into_inner);
        let mut fresh = BTreeMap::new();
        let mut logins = Logins::default();
        for (name, user) in users {
            let kept = catalog.compiled(&name, user);
            if kept.user().issuer().is_some() {
                logins.insert(name, kept);
            } else {
                fresh.insert(name, kept);
            }
        }
        for (name, had) in &catalog.users {
            if !fresh.contains_key(name) {
                had.removed();
            }
        }
        for name in catalog.logins.names() {
            if let (Some(had), None) = (catalog.logins.get(name), logins.get(name)) {
                had.removed();
            }
        }
        catalog.users = fresh;
        catalog.logins = logins;
        self.finish_mutation(catalog.users.is_empty());
        drop(catalog);
        self.changed();
    }

    /// The user or temporary login `name`; `default` is the default user
    /// until changed.
    #[must_use]
    pub fn get(&self, name: &[u8]) -> Option<User> {
        let catalog = self.read();
        let kept = catalog.user(name).or_else(|| catalog.logins.get(name))?;
        Some(kept.user().clone())
    }

    /// Every user, `default` among them, by name; no temporary login, which
    /// [`Self::issued`] tells of.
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

    /// Every user's name, `default` among them; no temporary login's.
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
    /// some enabled user has a password, or while one may have (ADR-063).
    #[must_use]
    pub fn open(&self) -> Session {
        let catalog = self.read();
        let mut session = Session {
            seen: self.hot.changes.load(Ordering::Acquire),
            auth_required: catalog.auth_required() || self.partial(),
            ..Session::default()
        };
        if let Some(rights) = catalog.rights(b"default") {
            session.revision = rights.own.revision;
            session.hold(rights);
        }
        session
    }

    /// What signing in as `name` at `now_ms` takes, and the session it
    /// makes.
    #[must_use]
    pub fn credential(&self, name: &[u8], now_ms: u64) -> Credential {
        let catalog = self.read();
        let Some(rights) = catalog
            .rights(name)
            .filter(|rights| rights.active(|| now_ms))
        else {
            return Credential::Refused;
        };
        let mut session = Session {
            user: Some(name.to_vec()),
            revision: rights.own.revision,
            seen: self.hot.changes.load(Ordering::Acquire),
            ..Session::default()
        };
        session.hold(rights);
        match rights.own.user().password() {
            // The user may have got one since.
            None if self.partial() => Credential::Refused,
            None => Credential::Open(session),
            Some(digest) if rights.issuer.is_some() => {
                Credential::Digest(digest.to_owned(), session)
            }
            Some(hash) => Credential::Hash(hash.to_owned(), session),
        }
    }

    /// Whether `session` still holds, noting the changes it has now seen:
    /// false once its user's credentials changed or the user was removed,
    /// and for a temporary login once its issuer is off or gone (ADR-062).
    /// Without a change since, it answers without the lock.
    pub fn current(&self, session: &mut Session) -> bool {
        if self.hot.changes.load(Ordering::Acquire) == session.seen {
            return true;
        }
        let catalog = self.read();
        let kept = catalog.rights(session.user()).filter(|rights| {
            rights.own.revision == session.revision
                && rights.issuer.is_none_or(|issuer| issuer.enabled())
        });
        let Some(rights) = kept else {
            session.cached = None;
            session.issuer = None;
            return false;
        };
        session.hold(rights);
        session.seen = self.hot.changes.load(Ordering::Acquire);
        true
    }
}

#[cfg(test)]
mod tests;
