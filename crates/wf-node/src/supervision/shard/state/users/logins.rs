//! What shard 0 decides of temporary logins (ADR-062). It holds the issuer
//! as it is now, so it checks what the issuer may give here, where the
//! issuer cannot change in between.

use wf_application::authorization::issued::{self, Issue, MAX_LOGINS, MAX_OF_ISSUER};
use wf_application::authorization::{SignedIn, User};
use wf_application::commands::flow::Term;
use wf_application::commands::flow::governance::Kind;
use wf_application::commands::flow::term::map;
use wf_application::commands::gateway::refused;
use wf_application::commands::queue::ServiceError;
use wf_consensus::group::LOGINS;

use super::super::super::command::Logged;
use super::super::ShardState;
use super::Decided;

/// How long a login is kept after its end: members whose clocks are behind
/// still know it then as one that ended.
const GRACE_MS: u64 = 60_000;
/// Whoever asks signed in as the user was before.
const CHANGED: &str = "NOAUTH session credentials changed";
/// The most logins one sweep removes.
const SWEPT: usize = 256;

/// A change to the temporary logins.
pub(crate) enum LoginChange {
    /// `ACL ISSUE`: the login asked for, under a name no one has, with the
    /// digest of its secret.
    Issue {
        name: Vec<u8>,
        issue: Box<Issue>,
        digest: String,
    },
    /// `ACL RENEW`: the login lasts `ttl_ms` from now, or as long as it did.
    Renew { name: Vec<u8>, ttl_ms: u64 },
    /// `ACL REVOKE`.
    Revoke(Revoked),
}

/// Which temporary logins are revoked.
pub(crate) enum Revoked {
    /// These; a name that is no login is passed over.
    Named(Vec<Vec<u8>>),
    /// All of this issuer.
    Of(Vec<u8>),
}

/// A reply and what it logs, or why not.
type Outcome = Result<(Term, Vec<Logged>), ServiceError>;

fn rejected(text: String) -> ServiceError {
    ServiceError::rejected(text)
}

/// Refuses `caller` a login of `issuer`, another, without the right to
/// `command`.
fn check_owner(
    (name, caller): (&[u8], &User),
    issuer: &[u8],
    command: &str,
) -> Result<(), ServiceError> {
    if issuer == name || caller.allows(command) {
        return Ok(());
    }
    Err(ServiceError::NoPerm(format!(
        "NOPERM another user's temporary logins need the right to run '{}'",
        command.to_ascii_lowercase()
    )))
}

/// How long login `name` of `issuer` lasts.
fn lasts(name: &[u8], login: &User, issuer: &User) -> Term {
    let own = login.expires_at_ms().unwrap_or(0);
    let ends = issuer.expires_at_ms().map_or(own, |end| end.min(own));
    let last = login.renewals().map(|renewals| renewals.until_ms);
    map(vec![
        ("username", Term::Bin(name.to_vec())),
        ("expires_at_ms", Term::int(ends)),
        ("max_expires_at_ms", last.map_or(Term::Nil, Term::int)),
    ])
}

impl ShardState {
    /// What `caller` does to the temporary logins at `now_ms`.
    pub(super) fn change_login(
        &mut self,
        caller: &SignedIn,
        change: LoginChange,
        now_ms: u64,
    ) -> Decided {
        match self.decide_login(caller, change, now_ms) {
            Ok((reply, logged)) if logged.is_empty() => (Ok(reply), None),
            Ok((reply, logged)) => (Ok(reply), Some(Logged::Group(logged))),
            Err(error) => (Err(error), None),
        }
    }

    fn decide_login(&mut self, caller: &SignedIn, change: LoginChange, now_ms: u64) -> Outcome {
        // Where it was asked may not know yet that the session ended.
        let user = self
            .kept_user(caller.name())
            .filter(|user| caller.holds(user))
            .ok_or_else(|| ServiceError::NoAuth(CHANGED.to_owned()))?;
        let caller = caller.name();
        let itself = matches!(&change, LoginChange::Renew { name, .. } if name == caller);
        if !(itself && user.issuer().is_some()) {
            issued::may_issue(caller, &user, now_ms).map_err(refused)?;
        }
        match change {
            LoginChange::Issue {
                name,
                issue,
                digest,
            } => {
                if self.governance.contains_key(&(Kind::User, name.clone())) {
                    return Err(rejected("ERR the name is taken; try again".to_owned()));
                }
                self.require_level(LOGINS, "ACL ISSUE")?;
                let login = issue
                    .login(caller, &user, digest, now_ms)
                    .map_err(refused)?;
                let ended = self.room(caller, now_ms)?;
                let mut logged = self.remove_logins(&ended);
                logged.push(self.store_user(&name, Some(&login)));
                Ok((lasts(&name, &login, &user), logged))
            }
            LoginChange::Renew { name, ttl_ms } => {
                self.renew_login((caller, &user), &name, ttl_ms, now_ms)
            }
            LoginChange::Revoke(which) => self.revoke_logins((caller, &user), which),
        }
    }

    /// The user or login `name` as the view has it.
    fn kept_user(&self, name: &[u8]) -> Option<User> {
        self.users.as_ref()?.get(name)
    }

    /// The logins to remove for one more of `issuer`: none while there is
    /// room, then some that ended and were not swept yet.
    fn room(&self, issuer: &[u8], now_ms: u64) -> Result<Vec<Vec<u8>>, ServiceError> {
        let users = self.users.as_ref().ok_or(ServiceError::Unavailable)?;
        let (own, all) = users.issued_count(issuer);
        if own >= MAX_OF_ISSUER {
            let ended = users.ended(now_ms, Some(issuer), SWEPT);
            if ended.is_empty() {
                return Err(rejected(format!(
                    "ERR a user has at most {MAX_OF_ISSUER} temporary logins at a time; revoke \
                     some or let them last shorter"
                )));
            }
            return Ok(ended);
        }
        if all >= MAX_LOGINS {
            let ended = users.ended(now_ms, None, SWEPT);
            if ended.is_empty() {
                return Err(rejected(format!(
                    "ERR there are {MAX_LOGINS} temporary logins, as many as are kept"
                )));
            }
            return Ok(ended);
        }
        Ok(Vec::new())
    }

    fn renew_login(
        &mut self,
        caller: (&[u8], &User),
        name: &[u8],
        ttl_ms: u64,
        now_ms: u64,
    ) -> Outcome {
        let shown = String::from_utf8_lossy(name);
        let ended = || rejected(format!("ERR no temporary login '{shown}'; issue another"));
        let login = self.kept_user(name).ok_or_else(ended)?;
        let issuer = login.issuer().ok_or_else(ended)?.to_vec();
        let itself = caller.0 == name;
        if !itself {
            check_owner(caller, &issuer, "ACL.SETUSER")?;
        }
        let of = self.kept_user(&issuer).ok_or_else(ended)?;
        if !login.active(now_ms) || !of.active(now_ms) {
            return Err(ended());
        }
        let ttl_ms = if itself {
            let may = issued::itself(&login, &issuer, &of, now_ms).map_err(refused)?;
            ttl_ms.min(may.ttl_ms)
        } else {
            ttl_ms
        };
        let ends = issued::renewed(&login, &of, ttl_ms, now_ms);
        if login.expires_at_ms() == Some(ends) {
            return Ok((lasts(name, &login, &of), Vec::new()));
        }
        let login = login.until(ends);
        let logged = self.store_user(name, Some(&login));
        Ok((lasts(name, &login, &of), vec![logged]))
    }

    fn revoke_logins(&mut self, caller: (&[u8], &User), which: Revoked) -> Outcome {
        let logged = match which {
            Revoked::Of(issuer) => {
                check_owner(caller, &issuer, "ACL.DELUSER")?;
                self.remove_logins_of(&issuer)
            }
            Revoked::Named(names) => {
                let names = self.logins_among(caller, names)?;
                self.remove_logins(&names)
            }
        };
        let count = u64::try_from(logged.len()).unwrap_or(u64::MAX);
        Ok((Term::int(count), logged))
    }

    /// Those of `names` that are temporary logins, once each.
    fn logins_among(
        &self,
        caller: (&[u8], &User),
        mut names: Vec<Vec<u8>>,
    ) -> Result<Vec<Vec<u8>>, ServiceError> {
        names.sort_unstable();
        names.dedup();
        let mut logins = Vec::with_capacity(names.len());
        for name in names {
            let login = self.kept_user(&name);
            if let Some(issuer) = login.as_ref().and_then(User::issuer) {
                check_owner(caller, issuer, "ACL.DELUSER")?;
                logins.push(name);
            }
        }
        Ok(logins)
    }

    fn remove_logins(&mut self, names: &[Vec<u8>]) -> Vec<Logged> {
        names
            .iter()
            .map(|name| self.store_user(name, None))
            .collect()
    }

    /// Removes the logins `issuer` made. Whoever removes the issuer logs them
    /// before it: a group too large for one record is logged in parts, and a
    /// login must not be left to a later user of its issuer's name.
    pub(super) fn remove_logins_of(&mut self, issuer: &[u8]) -> Vec<Logged> {
        let names = self
            .users
            .as_ref()
            .map_or_else(Vec::new, |users| users.issued_names(Some(issuer)));
        self.remove_logins(&names)
    }

    pub(super) fn sweep_logins(&mut self, now_ms: u64) -> Decided {
        let names = self.users.as_ref().map_or_else(Vec::new, |users| {
            users.ended(now_ms.saturating_sub(GRACE_MS), None, SWEPT)
        });
        let logged = self.remove_logins(&names);
        let count = u64::try_from(logged.len()).unwrap_or(u64::MAX);
        let logged = (!logged.is_empty()).then_some(Logged::Group(logged));
        (Ok(Term::int(count)), logged)
    }
}
