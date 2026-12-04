//! The users' catalog on shard 0 (ADR-030): each user a governance record
//! of its own kind, decided, stored and logged here, so the group
//! replicates it and snapshots hold it; storing one puts it in the
//! node-wide view connections read, on a leader and on followers alike.

use std::sync::Arc;

use wf_application::authorization::{Rule, User, Users};
use wf_application::commands::flow::Term;
use wf_application::commands::flow::governance::Kind;
use wf_application::commands::queue::{Partition, ServiceError};

use super::super::command::Logged;
use super::ShardState;

/// A change to one user.
pub(crate) enum UserChange {
    /// `ACL SETUSER`: rules whose passwords are already hashes.
    Set(Vec<Rule>),
    /// `ACL DELUSER`.
    Delete,
}

impl ShardState {
    /// Keeps `users` current: the users stored now, then every change.
    pub(crate) fn keep_users(&mut self, users: Arc<Users>) {
        users.replace(
            self.governance
                .iter()
                .filter(|((kind, _), _)| *kind == Kind::User)
                .filter_map(|((_, name), value)| Some((name.clone(), User::decode(value).ok()?))),
        );
        self.users = Some(users);
    }

    /// Puts a stored or removed user in the view, if this shard keeps one.
    pub(super) fn show_user(&self, name: &[u8], value: Option<&[u8]>) {
        if let Some(users) = &self.users {
            users.put(name, value.and_then(|value| User::decode(value).ok()));
        }
    }

    /// Decides `change` to user `name`: its reply and the change to log.
    pub(crate) fn user_command(
        &mut self,
        name: &[u8],
        change: UserChange,
    ) -> (Result<Term, ServiceError>, Option<Logged>) {
        let key = (Kind::User, name.to_vec());
        let (value, reply) = match change {
            UserChange::Delete if name == b"default" => {
                let refusal = "ERR The 'default' user cannot be removed";
                return (Err(ServiceError::rejected(refusal.to_owned())), None);
            }
            UserChange::Delete if !self.governance.contains_key(&key) => {
                return (Ok(Term::int(0)), None);
            }
            UserChange::Delete => (None, Term::int(1)),
            UserChange::Set(rules) => {
                let stored = self.governance.get(&key).map(|value| User::decode(value));
                let mut user = match stored {
                    Some(Ok(user)) => user,
                    Some(Err(error)) => return (Err(ServiceError::rejected(error)), None),
                    None if name == b"default" => User::default_user(),
                    None => User::new(),
                };
                if let Err(error) = user.apply(&rules) {
                    return (Err(ServiceError::rejected(error)), None);
                }
                (Some(user.encode()), Term::text("OK"))
            }
        };
        let logged = Logged::Governance {
            partition: Partition::parse(name),
            kind: Kind::User.tag(),
            name: name.to_vec(),
            value: value.clone(),
        };
        self.store_governance(key, value);
        (Ok(reply), Some(logged))
    }
}
