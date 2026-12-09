//! The users' catalog on shard 0 (ADR-030): each user a governance record
//! of its own kind, decided, stored and logged here, so the group
//! replicates it and snapshots hold it; storing one puts it in the
//! node-wide view connections read, on a leader and on followers alike.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use wf_application::authorization::{Rule, User, Users};
use wf_application::commands::flow::Term;
use wf_application::commands::flow::governance::Kind;
use wf_application::commands::queue::{Partition, ServiceError};

use super::super::command::Logged;
use super::ShardState;

/// A change to the users.
pub(crate) enum UserChange {
    /// `ACL SETUSER`: a user's rules, their passwords already hashes.
    Set(Vec<u8>, Vec<Rule>),
    /// `ACL DELUSER` of one user.
    Delete(Vec<u8>),
    /// `ACL LOAD`: every user, from the users' file.
    Load(Vec<(Vec<u8>, User)>),
}

/// A decided change's reply and what it logs.
type Decided = (Result<Term, ServiceError>, Option<Logged>);

impl ShardState {
    /// Keeps `users` current: the users stored now, then every change.
    pub(crate) fn keep_users(&mut self, users: Arc<Users>, active: Arc<AtomicBool>) {
        let mut any = false;
        users.replace(
            self.governance
                .iter()
                .filter(|((kind, _), _)| *kind == Kind::User)
                .filter_map(|((_, name), value)| {
                    let user = User::decode(value).ok()?;
                    any = true;
                    Some((name.clone(), user))
                }),
        );
        if any {
            active.store(true, Ordering::Release);
        }
        self.users = Some((users, active));
    }

    /// Puts a stored or removed user in the view, if this shard keeps one.
    pub(super) fn show_user(&self, name: &[u8], value: Option<&[u8]>) {
        if let Some((users, active)) = &self.users {
            users.put(name, value.and_then(|value| User::decode(value).ok()));
            active.store(true, Ordering::Release);
        }
    }

    /// Decides `change`: its reply and the change to log.
    pub(crate) fn user_command(&mut self, change: UserChange) -> Decided {
        match change {
            UserChange::Set(name, rules) => self.set_user(&name, &rules),
            UserChange::Delete(name) => self.delete_user(&name),
            UserChange::Load(users) => self.load_users(users),
        }
    }

    /// Stores user `name` as `value` (`None`: removed); the change to log.
    fn store_user(&mut self, name: &[u8], value: Option<Vec<u8>>) -> Logged {
        let logged = Logged::Governance {
            partition: Partition::parse(name),
            kind: Kind::User.tag(),
            name: name.to_vec(),
            value: value.clone(),
        };
        self.store_governance((Kind::User, name.to_vec()), value);
        logged
    }

    fn set_user(&mut self, name: &[u8], rules: &[Rule]) -> Decided {
        let stored = self
            .governance
            .get(&(Kind::User, name.to_vec()))
            .map(|value| User::decode(value));
        let mut user = match stored {
            Some(Ok(user)) => user,
            Some(Err(error)) => return (Err(ServiceError::rejected(error)), None),
            None if name == b"default" => User::default_user(),
            None => User::new(),
        };
        if let Err(error) = user.apply(rules) {
            return (Err(ServiceError::rejected(error)), None);
        }
        let logged = self.store_user(name, Some(user.encode()));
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
        let logged = self.store_user(name, None);
        (Ok(Term::int(1)), Some(logged))
    }

    /// `ACL LOAD`: the users become `users` (a file's, `default` among
    /// them), logged as one change, so a load is all or nothing.
    fn load_users(&mut self, users: Vec<(Vec<u8>, User)>) -> Decided {
        let gone: Vec<Vec<u8>> = self
            .governance
            .keys()
            .filter(|(kind, name)| {
                *kind == Kind::User && !users.iter().any(|(kept, _)| kept == name)
            })
            .map(|(_, name)| name.clone())
            .collect();
        let mut logged: Vec<Logged> = gone
            .iter()
            .map(|name| self.store_user(name, None))
            .collect();
        for (name, user) in users {
            logged.push(self.store_user(&name, Some(user.encode())));
        }
        (Ok(Term::text("OK")), Some(Logged::Group(logged)))
    }
}
