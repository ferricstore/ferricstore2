//! The temporary logins in the view (ADR-062). A new or a renewed one is no
//! concern of the other connections, so it wakes none of them, and no
//! change of one is written to `acl.conf`.

use std::sync::{Arc, PoisonError};

use super::super::user::User;
use super::{Catalog, Users};
use crate::commands::queue::Cancellation;

/// Whom a change of the view concerns.
enum Concerns {
    /// None but who signs in as this login later.
    NoOne,
    /// The connections signed in as this login.
    Sessions,
    /// Every connection, and the users' file.
    Users,
}

impl Catalog {
    fn remove(&mut self, name: &[u8], now_ms: impl FnOnce() -> u64) -> Concerns {
        let Some(login) = self.logins.remove(name) else {
            if let Some(had) = self.users.remove(name) {
                had.removed();
            }
            return Concerns::Users;
        };
        let ended = login.expires_at_ms().is_some_and(|at| at <= now_ms());
        login.removed();
        // Its own connections closed when it ended. A claim of its may still
        // wait on one that signed in as another since.
        if ended {
            Cancellation::look_again();
            Concerns::NoOne
        } else {
            Concerns::Sessions
        }
    }

    fn put(&mut self, name: &[u8], user: Option<User>, now_ms: impl FnOnce() -> u64) -> Concerns {
        let Some(user) = user else {
            return self.remove(name, now_ms);
        };
        if user.issuer().is_none() {
            let kept = self.compiled(name, user);
            self.logins.remove(name);
            self.users.insert(name.to_vec(), kept);
            return Concerns::Users;
        }
        if let Some(login) = self
            .logins
            .get(name)
            .filter(|login| login.user().same_credentials(&user))
        {
            let sooner = user.expires_at_ms() < login.expires_at_ms();
            let renewed = Arc::new(login.renewed(user));
            self.logins.insert(name.to_vec(), renewed);
            // A connection waits for the end it knows; a later one it looks
            // up then.
            return if sooner {
                Concerns::Sessions
            } else {
                Concerns::NoOne
            };
        }
        let kept = self.compiled(name, user);
        let before = self.logins.insert(name.to_vec(), kept).is_some();
        let was_user = self.users.remove(name).is_some();
        match (was_user, before) {
            (true, _) => Concerns::Users,
            (false, true) => Concerns::Sessions,
            (false, false) => Concerns::NoOne,
        }
    }
}

impl Users {
    /// As [`Self::put`], with the time to tell a login that ended from one
    /// that was revoked: only a revocation has connections to wake.
    pub fn put_at(&self, name: &[u8], user: Option<User>, now_ms: impl FnOnce() -> u64) {
        let mut catalog = self.catalog.write().unwrap_or_else(PoisonError::into_inner);
        let concerns = catalog.put(name, user, now_ms);
        if matches!(concerns, Concerns::NoOne) {
            return;
        }
        self.finish_mutation(catalog.users.is_empty());
        drop(catalog);
        if matches!(concerns, Concerns::Users) {
            self.changed();
        }
    }

    /// The temporary logins, of issuer `by` or all, by name.
    #[must_use]
    pub fn issued(&self, by: Option<&[u8]>) -> Vec<(Vec<u8>, User)> {
        let catalog = self.read();
        let show = |name: &Vec<u8>| {
            let login = catalog.logins.get(name)?;
            Some((name.clone(), login.user().clone()))
        };
        match by {
            Some(issuer) => catalog.logins.of(issuer).filter_map(show).collect(),
            None => catalog.logins.names().filter_map(show).collect(),
        }
    }

    /// The names [`Self::issued`] tells of.
    #[must_use]
    pub fn issued_names(&self, by: Option<&[u8]>) -> Vec<Vec<u8>> {
        let catalog = self.read();
        match by {
            Some(issuer) => catalog.logins.of(issuer).cloned().collect(),
            None => catalog.logins.names().cloned().collect(),
        }
    }

    /// How many temporary logins `issuer` has, and how many there are.
    #[must_use]
    pub fn issued_count(&self, issuer: &[u8]) -> (usize, usize) {
        let catalog = self.read();
        (catalog.logins.count_of(issuer), catalog.logins.len())
    }

    /// At most `most` temporary logins, of issuer `by` or all, that ended by
    /// `at_ms`.
    #[must_use]
    pub fn ended(&self, at_ms: u64, by: Option<&[u8]>, most: usize) -> Vec<Vec<u8>> {
        let catalog = self.read();
        let is_of = |name: &Vec<u8>| {
            by.is_none_or(|issuer| {
                let login = catalog.logins.get(name);
                login.and_then(|login| login.user().issuer()) == Some(issuer)
            })
        };
        let ended = catalog.logins.ended(at_ms);
        ended
            .filter(|name| is_of(name))
            .take(most)
            .cloned()
            .collect()
    }
}
