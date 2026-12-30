//! The users' catalog on shard 0 (ADR-030): each user a governance record
//! of its own kind, decided, stored and logged here, so the group
//! replicates it and snapshots hold it; storing one puts it in the
//! node-wide view connections read, on a leader and on followers alike.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use wf_application::authorization::{Rule, SignedIn, User, Users};
use wf_application::commands::flow::Term;
use wf_application::commands::flow::governance::Kind;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_consensus::group::LOGINS;

use super::super::command::Logged;
use super::ShardState;

mod logins;
#[cfg(test)]
mod tests;

pub(crate) use logins::{LoginChange, Revoked};

/// A change to the users.
pub(crate) enum UserChange {
    /// `ACL SETUSER`: a user's rules, their passwords already hashes.
    Set(Vec<u8>, Vec<Rule>),
    /// `ACL DELUSER` of one user.
    Delete(Vec<u8>),
    /// `ACL LOAD`: every user, from the users' file.
    Load(Vec<(Vec<u8>, User)>),
    /// A temporary login (ADR-062) that user `caller` issues, renews or
    /// revokes at `now_ms`.
    Login {
        caller: SignedIn,
        change: Box<LoginChange>,
        now_ms: u64,
    },
    /// Removes temporary logins that ended a while before `now_ms`.
    Sweep { now_ms: u64 },
}

/// Now, to tell a login that ended from one that was revoked: only the view
/// asks, never a decision.
fn wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}

/// The user a stored form names. One this release cannot read is left out,
/// so it cannot sign in; `default` is off then, since it is open to all
/// where it is not there.
fn read(name: &[u8], value: &[u8]) -> Option<User> {
    match User::decode(value) {
        Ok(user) => Some(user),
        Err(_) => (name == b"default").then(User::new),
    }
}

/// A decided change's reply and what it logs.
type Decided = (Result<Term, ServiceError>, Option<Logged>);

impl ShardState {
    /// Keeps `users` current: the users stored now, then every change.
    pub(crate) fn keep_users(&mut self, users: Arc<Users>) {
        let kept: Vec<(Vec<u8>, User)> = self
            .governance
            .iter()
            .filter(|((kind, _), _)| *kind == Kind::User)
            .filter_map(|((_, name), value)| Some((name.clone(), read(name, value)?)))
            .collect();
        if kept.iter().any(|(_, user)| user.tells_of_logins()) {
            self.stored_at(LOGINS);
        }
        users.replace(kept);
        self.users = Some(users);
    }

    /// Puts a stored or removed user in the view, if this shard keeps one.
    pub(super) fn show_user(&self, name: &[u8], value: Option<&[u8]>) {
        if let Some(users) = &self.users {
            let user = value.and_then(|value| read(name, value));
            users.put_at(name, user, wall_ms);
        }
    }

    /// Decides `change`: its reply and the change to log.
    pub(crate) fn user_command(&mut self, change: UserChange) -> Decided {
        match change {
            UserChange::Set(name, rules) => self.set_user(&name, &rules),
            UserChange::Delete(name) => self.delete_user(&name),
            UserChange::Load(users) => self.load_users(users),
            UserChange::Login {
                caller,
                change,
                now_ms,
            } => self.change_login(&caller, *change, now_ms),
            UserChange::Sweep { now_ms } => self.sweep_logins(now_ms),
        }
    }

    /// Stores user `name` as `user` (`None`: removed); the change to log.
    fn store_user(&mut self, name: &[u8], user: Option<&User>) -> Logged {
        if user.is_some_and(User::tells_of_logins) {
            self.writes_at(LOGINS);
        }
        let value = user.map(User::encode);
        let logged = Logged::Governance {
            partition: Partition::parse(name),
            kind: Kind::User.tag(),
            name: name.to_vec(),
            value: value.clone(),
        };
        self.store_governance((Kind::User, name.to_vec()), value);
        logged
    }

    /// Refuses a user that an earlier member could not read while there may be
    /// one (ADR-047): it would leave the user out, and is open to all once it
    /// left out the last with a password.
    fn check_readable(&self, user: &User) -> Result<(), ServiceError> {
        if user.tells_of_logins() {
            self.require_level(LOGINS, "a user with a rule on 'acl|issue'")?;
        }
        Ok(())
    }

    fn set_user(&mut self, name: &[u8], rules: &[Rule]) -> Decided {
        let stored = self
            .governance
            .get(&(Kind::User, name.to_vec()))
            .map(|value| User::decode(value));
        let mut user = match stored {
            Some(Ok(user)) if user.issuer().is_some() => {
                let refusal = "ERR a temporary login is not changed: renew or revoke it, or \
                               issue another";
                return (Err(ServiceError::rejected(refusal.to_owned())), None);
            }
            Some(Ok(user)) => user,
            Some(Err(error)) => return (Err(ServiceError::rejected(error)), None),
            None if name == b"default" => User::default_user(),
            None => User::new(),
        };
        let applied = user.apply(rules).map_err(ServiceError::rejected);
        if let Err(error) = applied.and_then(|()| self.check_readable(&user)) {
            return (Err(error), None);
        }
        let logged = self.store_user(name, Some(&user));
        (Ok(Term::text("OK")), Some(logged))
    }

    fn delete_user(&mut self, name: &[u8]) -> Decided {
        if name == b"default" {
            let refusal = "ERR The 'default' user cannot be removed";
            return (Err(ServiceError::rejected(refusal.to_owned())), None);
        }
        if !self.governance.contains_key(&(Kind::User, name.to_vec())) {
            return (Ok(Term::int(0)), None);
        }
        let mut logged = self.remove_logins_of(name);
        logged.push(self.store_user(name, None));
        (Ok(Term::int(1)), Some(Logged::Group(logged)))
    }

    /// `ACL LOAD`: the users become `users` (a file's, `default` among
    /// them), logged as one change, so a load is all or nothing. The
    /// temporary logins of those who stay do too (ADR-062).
    fn load_users(&mut self, users: Vec<(Vec<u8>, User)>) -> Decided {
        if let Err(error) = users
            .iter()
            .try_for_each(|(_, user)| self.check_readable(user))
        {
            return (Err(error), None);
        }
        let kept = |name: &[u8]| users.iter().any(|(kept, _)| kept == name);
        let logins: BTreeMap<Vec<u8>, Option<Vec<u8>>> = self
            .users
            .iter()
            .flat_map(|view| view.issued(None))
            .map(|(name, login)| (name, login.issuer().map(<[u8]>::to_vec)))
            .collect();
        let of_a_login = |name: &Vec<u8>| logins.contains_key(name);
        let (mut gone, issuers): (Vec<Vec<u8>>, Vec<Vec<u8>>) = self
            .governance
            .keys()
            .filter(|(kind, _)| *kind == Kind::User)
            .map(|(_, name)| name)
            .filter(|name| match logins.get(*name) {
                Some(issuer) => !issuer.as_deref().is_some_and(kept),
                None => !kept(name),
            })
            .cloned()
            .partition(of_a_login);
        // Logins before their issuers: see `remove_logins_of`.
        gone.extend(issuers);
        let mut logged: Vec<Logged> = gone
            .iter()
            .map(|name| self.store_user(name, None))
            .collect();
        for (name, user) in users {
            logged.push(self.store_user(&name, Some(&user)));
        }
        (Ok(Term::text("OK")), Some(Logged::Group(logged)))
    }
}
