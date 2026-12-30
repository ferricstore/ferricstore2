//! The commands of temporary logins (ADR-062): `ACL ISSUE`, `RENEW`,
//! `REVOKE` and `ISSUED`. Shard 0 decides the first three; the last reads
//! this member's view. The secret is made here and told once: the log and
//! the other members get its digest.

use std::sync::Arc;

use ring::rand::{SecureRandom, SystemRandom};
use wf_application::authorization::issued::{self, Issue};
use wf_application::authorization::secret::{self, SECRET_BYTES};
use wf_application::authorization::{User, base64url};
use wf_application::commands::flow::Term;
use wf_application::commands::flow::term::map;
use wf_application::commands::gateway::refused;
use wf_application::commands::queue::{Reply, ServiceError};

use crate::supervision::shard::Request;
use crate::supervision::shard::state::{LoginChange, Revoked, UserChange};

use super::super::admission::Class;
use super::super::router::Router;
use super::{OWNER, rejected, wall_ms};

/// The random bytes in a login's name, so that no two are the same and none
/// is guessed: 20 letters.
const NAME_BYTES: usize = 15;

/// `N` random bytes as text that fits in a URL.
fn random<const N: usize>() -> Result<String, ServiceError> {
    let mut bytes = [0_u8; N];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| ServiceError::Unavailable)?;
    Ok(base64url::encode(&bytes))
}

/// Has shard 0 decide `change` for `caller`.
fn decide(router: &Router, caller: &[u8], change: LoginChange, reply: Reply<Term>) {
    router.send(
        OWNER,
        Request::User {
            change: UserChange::Login {
                caller: caller.to_vec(),
                change: Box::new(change),
                now_ms: wall_ms(),
            },
            done: reply,
        },
    );
}

/// `ACL ISSUE`: replies the login's name, its password, which nothing tells
/// again, and when it ends.
pub(super) fn issue(router: &Arc<Router>, caller: &[u8], words: &[Vec<u8>], reply: Reply<Term>) {
    let made = Issue::read(words).map_err(rejected).and_then(|issue| {
        // It only adds, so a node that has hardly any room left takes none.
        router.admit([OWNER], Class::Adds)?;
        Ok((random::<NAME_BYTES>()?, random::<SECRET_BYTES>()?, issue))
    });
    let (id, password, issue) = match made {
        Ok(made) => made,
        Err(error) => return reply(Err(error)),
    };
    let change = LoginChange::Issue {
        name: format!("{}.{id}", issue.label()).into_bytes(),
        issue: Box::new(issue),
        digest: secret::digest(password.as_bytes()),
    };
    let told = Box::new(move |decided: Result<Term, ServiceError>| {
        reply(decided.map(|login| with_password(login, &password)));
    });
    decide(router, caller, change, told);
}

/// `login` as shard 0 replies it, and the password.
fn with_password(login: Term, password: &str) -> Term {
    let Term::Map(mut fields) = login else {
        return login;
    };
    let at = fields.len().min(1);
    fields.insert(at, (b"password".to_vec(), Term::text(password)));
    Term::Map(fields)
}

/// `ACL RENEW <username> TTL <seconds>`.
pub(super) fn renew(router: &Arc<Router>, caller: &[u8], words: &[Vec<u8>], reply: Reply<Term>) {
    let (name, seconds) = match words {
        [name, ttl, seconds] if ttl.eq_ignore_ascii_case(b"TTL") => (name, seconds),
        _ => return usage(reply, "ACL RENEW <username> TTL <seconds>"),
    };
    match issued::lasting_ms("TTL", seconds) {
        Ok(ttl_ms) => {
            let name = name.clone();
            decide(router, caller, LoginChange::Renew { name, ttl_ms }, reply);
        }
        Err(error) => reply(Err(rejected(error))),
    }
}

/// `ACL REVOKE <username>...` or `ACL REVOKE ALL [BY <issuer>]`: replies how
/// many are gone.
pub(super) fn revoke(router: &Arc<Router>, caller: &[u8], words: &[Vec<u8>], reply: Reply<Term>) {
    let which = match words {
        [all] if is(all, b"ALL") => Revoked::Of(caller.to_vec()),
        [all, by, issuer] if is(all, b"ALL") && is(by, b"BY") => Revoked::Of(issuer.clone()),
        [first, ..] if !is(first, b"ALL") => Revoked::Named(words.to_vec()),
        _ => {
            return usage(
                reply,
                "ACL REVOKE <username>... or ACL REVOKE ALL [BY <issuer>]",
            );
        }
    };
    decide(router, caller, LoginChange::Revoke(which), reply);
}

fn is(word: &[u8], name: &[u8]) -> bool {
    word.eq_ignore_ascii_case(name)
}

fn usage(reply: Reply<Term>, form: &str) {
    reply(Err(rejected(format!("ERR use {form}"))));
}

/// `ACL ISSUED`: the caller's logins; `BY <issuer>` or `ALL` for others' too.
pub(super) fn list(router: &Arc<Router>, caller: &[u8], words: &[Vec<u8>], reply: Reply<Term>) {
    let users = &router.access.users;
    let by = match words {
        [] => Some(caller),
        [all] if is(all, b"ALL") => None,
        [by, issuer] if is(by, b"BY") => Some(issuer.as_slice()),
        _ => return usage(reply, "ACL ISSUED [ALL | BY <issuer>]"),
    };
    let user = users.get(caller).unwrap_or_default();
    if let Err(refusal) = issued::may_issue(caller, &user, wall_ms()) {
        return reply(Err(refused(refusal)));
    }
    if by != Some(caller) && !user.allows("ACL.LIST") {
        return reply(Err(ServiceError::NoPerm(
            "NOPERM another user's temporary logins need the right to run 'acl.list'".to_owned(),
        )));
    }
    reply(Ok(Term::List(
        users
            .issued(by)
            .iter()
            .map(|(name, login)| shown(name, login))
            .collect(),
    )));
}

/// One login as `ACL ISSUED` tells it: never its digest.
fn shown(name: &[u8], login: &User) -> Term {
    map(vec![
        ("username", Term::Bin(name.to_vec())),
        (
            "issuer",
            Term::Bin(login.issuer().unwrap_or_default().to_vec()),
        ),
        (
            "expires_at_ms",
            Term::int(login.expires_at_ms().unwrap_or(0)),
        ),
        (
            "max_expires_at_ms",
            login
                .renewals()
                .map_or(Term::Nil, |renewals| Term::int(renewals.until_ms)),
        ),
        ("rules", Term::text(&login.given())),
    ])
}

/// Removes the logins that ended a while ago, if this member leads shard 0:
/// another refuses, and is told by it what went.
pub(in super::super) fn sweep(router: &Router) {
    let now_ms = wall_ms();
    if router.access.users.ended(now_ms, None, 1).is_empty() {
        return;
    }
    router.send(
        OWNER,
        Request::User {
            change: UserChange::Sweep { now_ms },
            done: Box::new(drop),
        },
    );
}
