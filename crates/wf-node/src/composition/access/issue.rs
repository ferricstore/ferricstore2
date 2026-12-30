//! The commands of temporary logins (ADR-062): `ACL ISSUE`, `RENEW`,
//! `REVOKE` and `ISSUED`. Shard 0 of the member that leads decides the first
//! three (`asked`); the last reads this member's view. The secret is made here
//! and told once: the log and the other members get its digest.

use std::collections::BTreeMap;
use std::sync::Arc;

use ring::rand::{SecureRandom, SystemRandom};
use wf_application::authorization::issued::{self, Issue};
use wf_application::authorization::secret::{self, SECRET_BYTES};
use wf_application::authorization::{SignedIn, User, base64url};
use wf_application::commands::flow::Term;
use wf_application::commands::flow::term::map;
use wf_application::commands::gateway::refused;
use wf_application::commands::queue::{Reply, ServiceError};

use crate::supervision::shard::Request;
use crate::supervision::shard::state::UserChange;

use super::super::router::Router;
use super::asked::{self, Asked, Command};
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

/// `ACL ISSUE`: replies the login's name, its password, which nothing tells
/// again, and when it ends.
pub(super) fn issue(
    router: &Arc<Router>,
    caller: &SignedIn,
    words: &[Vec<u8>],
    reply: Reply<Term>,
) {
    let made = Issue::read(words).map_err(rejected).and_then(|issue| {
        let name = format!("{}.{}", issue.label(), random::<NAME_BYTES>()?);
        Ok((name, random::<SECRET_BYTES>()?))
    });
    let (name, password) = match made {
        Ok(made) => made,
        Err(error) => return reply(Err(error)),
    };
    let digest = secret::digest(password.as_bytes());
    let made = [name.into_bytes(), digest.into_bytes()];
    let asked = Asked {
        caller: caller.clone(),
        command: Command::Issue,
        words: made.into_iter().chain(words.iter().cloned()).collect(),
    };
    let told = Box::new(move |decided: Result<Term, ServiceError>| {
        reply(decided.map(|login| with_password(login, &password)));
    });
    asked::decide(router, asked, told);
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

/// `ACL RENEW <username> TTL <seconds>`: replies when it ends then; and
/// `ACL REVOKE <username>...` or `ACL REVOKE ALL [BY <issuer>]`: how many are
/// gone.
pub(super) fn change(
    router: &Arc<Router>,
    (caller, command): (&SignedIn, Command),
    words: &[Vec<u8>],
    reply: Reply<Term>,
) {
    let asked = Asked {
        caller: caller.clone(),
        command,
        words: words.to_vec(),
    };
    asked::decide(router, asked, reply);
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
    let logins = users.issued(by);
    // When each issuer ends: there are many logins and few of them.
    let mut issuers = BTreeMap::new();
    let mut rows = Vec::with_capacity(logins.len());
    for (name, login) in &logins {
        let ends = login.issuer().and_then(|issuer| {
            let look = || users.get(issuer).and_then(|user| user.expires_at_ms());
            *issuers.entry(issuer).or_insert_with(look)
        });
        rows.push(shown(name, login, ends));
    }
    reply(Ok(Term::List(rows)));
}

/// One login as `ACL ISSUED` tells it, whose issuer ends at `issuer`: never
/// its digest.
fn shown(name: &[u8], login: &User, issuer: Option<u64>) -> Term {
    let (ends, last) = issued::ends(login, issuer);
    map(vec![
        ("username", Term::Bin(name.to_vec())),
        (
            "issuer",
            Term::Bin(login.issuer().unwrap_or_default().to_vec()),
        ),
        ("expires_at_ms", Term::int(ends)),
        ("max_expires_at_ms", last.map_or(Term::Nil, Term::int)),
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
