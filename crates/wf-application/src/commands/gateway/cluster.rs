//! The member role commands (ADR-020): `CLUSTER.ROLE` answers the role this
//! member holds, and `CLUSTER.PROMOTE <node>` and `CLUSTER.DEMOTE <node>`
//! make a replica a voter and a voter a replica. `<node>` is a member's
//! name as the slot table names it; any other name is refused before the
//! node is asked. `CLUSTER.UPGRADE` raises the group's format level
//! ([`upgrade`], ADR-047).

mod upgrade;

use crate::commands::flow::Term;
use crate::commands::queue::{MemberRole, ServiceError};

use super::{Caller, Done};

fn rejected(text: String) -> ServiceError {
    ServiceError::rejected(text)
}

/// Whether `upper`, a command name in upper case, is a member role
/// command or `CLUSTER.UPGRADE`.
pub(super) fn is_cluster(upper: &[u8]) -> bool {
    matches!(
        upper,
        b"CLUSTER.ROLE" | b"CLUSTER.PROMOTE" | b"CLUSTER.DEMOTE" | b"CLUSTER.UPGRADE"
    )
}

/// The members' names, in id order; refused on a node without a group.
fn named(caller: &Caller<'_>) -> Result<Vec<String>, ServiceError> {
    let names = caller.members.names();
    if names.is_empty() {
        return Err(rejected("ERR this node is not in a group".to_owned()));
    }
    Ok(names)
}

/// The member that `name` names, as the slot table names members.
fn member(caller: &Caller<'_>, name: &[u8]) -> Result<u64, ServiceError> {
    let names = named(caller)?;
    caller.members.id(name).ok_or_else(|| {
        rejected(format!(
            "ERR unknown node {}; expected one of {}",
            String::from_utf8_lossy(name),
            names.join(", ")
        ))
    })
}

/// Runs command `upper` (in upper case, one [`is_cluster`] names) with
/// `args`.
pub(super) fn run(caller: &Caller<'_>, upper: &[u8], args: &[Term], done: Done) {
    if upper == b"CLUSTER.UPGRADE" {
        return upgrade::run(caller, args, done);
    }
    let role = match upper {
        b"CLUSTER.PROMOTE" => Some(MemberRole::Voter),
        b"CLUSTER.DEMOTE" => Some(MemberRole::Replica),
        _ => None,
    };
    match (role, args) {
        (None, []) => done(Ok(Term::text(caller.service.role().name()))),
        (Some(role), [Term::Bin(name)]) => match member(caller, name) {
            Ok(member) => caller.service.change_role(
                member,
                role,
                Box::new(move |outcome| done(outcome.map(|()| Term::text("OK")))),
            ),
            Err(error) => done(Err(error)),
        },
        _ => done(Err(rejected(format!(
            "ERR wrong number of arguments for '{}' command",
            String::from_utf8_lossy(upper).to_ascii_lowercase()
        )))),
    }
}
