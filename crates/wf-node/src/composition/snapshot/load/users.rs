//! The users of a snapshot are shard 0's, whichever image held them.
//! Releases up to 0.2.16 loaded a user where its name hashes to, and the
//! next snapshot found it there: the node had lost it.

use std::collections::BTreeMap;

use wf_application::authorization::{Rule, User};
use wf_application::commands::flow::governance::Kind;
use wf_application::commands::queue::ServiceError;

use crate::supervision::shard::state::ShardState;

/// How many of the users that came back are named in the log.
const NAMED: usize = 20;

/// Each user of a snapshot, its stored form, and the image that held it.
pub(super) type Users = Vec<(usize, Vec<u8>, Vec<u8>)>;

/// Puts `users` in `first`, the shard that keeps them. What it had of a user
/// itself is newer than what another image has. One only another image has
/// comes back off: it could not sign in, and whoever deleted it since was
/// told there is no such user. `default` cannot be deleted, and without it
/// the node is open to all, so it comes back as it was.
pub(super) fn restore(first: &mut ShardState, users: Users) -> Result<(), ServiceError> {
    let (own, others): (Users, Users) = users.into_iter().partition(|(shard, ..)| *shard == 0);
    let mut lost: BTreeMap<Vec<u8>, Vec<u8>> = others
        .into_iter()
        .map(|(_, name, value)| (name, value))
        .collect();
    let tag = Kind::User.tag();
    for (_, name, value) in own {
        lost.remove(&name);
        first.restore_governance(tag, &name, Some(value))?;
    }
    let mut back = Vec::new();
    for (name, value) in lost {
        if name == b"default" {
            first.restore_governance(tag, &name, Some(value))?;
            continue;
        }
        first.restore_governance(tag, &name, Some(off(value)))?;
        back.push(String::from_utf8_lossy(&name).into_owned());
    }
    if !back.is_empty() {
        let count = back.len();
        back.truncate(NAMED);
        tracing::warn!(
            "{count} users that a release up to 0.2.16 had lost are back, switched off: {}. \
             Turn one on with ACL SETUSER <name> on, or remove it with ACL DELUSER <name>",
            back.join(", ")
        );
    }
    Ok(())
}

/// The user kept as `value`, off. One this release cannot read cannot sign
/// in either.
fn off(value: Vec<u8>) -> Vec<u8> {
    let user = User::decode(&value).and_then(|mut user| {
        user.apply(&[Rule::Off])?;
        Ok(user)
    });
    user.map_or(value, |user| user.encode())
}
