//! `CLUSTER.UPGRADE` (ADR-047), sent once every member runs a new release:
//! `STATUS` answers the format level the group writes, the one it can be
//! raised to, its leader and the newest level each member reads; `FINALIZE`
//! raises it, after which no member can go back to an older release.

use crate::commands::flow::{Term, term};
use crate::commands::queue::{FormatLevels, HeldBack, ServiceError};

use super::super::{Caller, Done};
use super::{named, rejected};

/// The members by name, in id order.
type Names = Vec<(String, u64)>;

/// The name of member `id`.
fn name(names: &Names, id: u64) -> Option<&str> {
    names
        .iter()
        .find(|(_, member)| *member == id)
        .map(|(name, _)| name.as_str())
}

/// The `STATUS` answer: `next` is nil while a member does not answer, and
/// so is that member's level.
fn status(names: &Names, leader: Option<u64>, levels: &FormatLevels) -> Term {
    let level = |level: Option<u16>| level.map_or(Term::Nil, |level| Term::Int(level.into()));
    let members = names
        .iter()
        .map(|(name, id)| {
            let newest = levels.newest.get(id).copied().flatten();
            (name.as_str(), level(newest))
        })
        .collect();
    let leader = leader
        .and_then(|leader| name(names, leader))
        .map_or(Term::Nil, Term::text);
    term::map(vec![
        ("active", level(Some(levels.active))),
        ("next", level(levels.target().ok())),
        ("leader", leader),
        ("members", term::map(members)),
    ])
}

/// The refusal when this member does not lead: names the leader when known,
/// or asks the client to reroute when none is.
fn not_leader(names: &Names, leader: Option<u64>) -> ServiceError {
    match leader.and_then(|id| name(names, id)) {
        Some(leader) => rejected(format!(
            "ERR the group's leader raises the format level; send CLUSTER.UPGRADE FINALIZE \
             to {leader}"
        )),
        None => ServiceError::Reroute,
    }
}

/// The refusal while the members of `held` keep the level where it is.
fn held_back(names: &Names, held: &HeldBack) -> ServiceError {
    let (members, why) = match held {
        HeldBack::Silent(members) => (members, "every member must run; no answer from"),
        HeldBack::Older(members) => (
            members,
            "every member must run the new release; an older one runs on",
        ),
        HeldBack::NotLeader(leader) => return not_leader(names, *leader),
    };
    let members: Vec<String> = members
        .iter()
        .map(|id| name(names, *id).map_or_else(|| format!("member {id}"), str::to_owned))
        .collect();
    rejected(format!(
        "ERR the format level is not raised: {why} {}",
        members.join(", ")
    ))
}

/// Runs `CLUSTER.UPGRADE` with `args`.
pub(super) fn run(caller: &Caller<'_>, args: &[Term], done: Done) {
    let finalize = match args {
        [Term::Bin(sub)] if sub.eq_ignore_ascii_case(b"STATUS") => false,
        [Term::Bin(sub)] if sub.eq_ignore_ascii_case(b"FINALIZE") => true,
        _ => {
            return done(Err(rejected(
                "ERR CLUSTER.UPGRADE takes STATUS or FINALIZE".to_owned(),
            )));
        }
    };
    let names: Names = match named(caller) {
        Ok(names) => names
            .into_iter()
            .filter_map(|name| caller.members.id(name.as_bytes()).map(|id| (name, id)))
            .collect(),
        Err(error) => return done(Err(error)),
    };
    let leader = caller.service.route().and_then(|route| route.leader);
    if !finalize {
        return caller.service.format_levels(Box::new(move |levels| {
            done(levels.map(|levels| status(&names, leader, &levels)));
        }));
    }
    caller.service.finalize_upgrade(Box::new(move |raised| {
        done(match raised {
            Ok(Ok(level)) => Ok(Term::Int(level.into())),
            Ok(Err(held)) => Err(held_back(&names, &held)),
            Err(ServiceError::Reroute) => Err(not_leader(&names, leader)),
            Err(error) => Err(error),
        });
    }));
}
