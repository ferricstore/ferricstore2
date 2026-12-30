//! `ACL ISSUE` (ADR-062): what is asked for, read, and the temporary login
//! it makes, which never has a right its issuer has not nor lasts longer.

use super::pattern::{Beyond, KeyRules};
use super::rules::{self, ISSUE, Rule, parse_rule};
use super::user::{NEVER_A_LOGIN, Renewals, User};
use super::users::Refusal;
use crate::commands::flow::create::MAX_TYPE_BYTES;

mod logins;
#[cfg(test)]
mod tests;

pub(super) use logins::Logins;

/// The longest a temporary login lasts without a renewal, and the longest it
/// renews itself for, in seconds: 7 days.
pub const MAX_TTL_SECONDS: u64 = 604_800;
/// The most temporary logins one user may have at a time.
pub const MAX_OF_ISSUER: usize = 10_000;
/// The most temporary logins a group keeps.
pub const MAX_LOGINS: usize = 20_000;
/// The longest label.
const MAX_LABEL_BYTES: usize = 64;
/// The most key patterns and types of one login, and the longest pattern: a
/// login is made for one job, and its rules are looked at for every command.
const MAX_LISTED: usize = 32;
const MAX_PATTERN_BYTES: usize = 256;
/// A login's label when none is asked for.
const LABEL: &str = "login";

/// A temporary login asked for.
///
/// ```
/// use wf_application::authorization::{User, issued::Issue, secret};
///
/// let words = ["TTL", "3600", "NAME", "mailer", "~acme:*", "+flow.claim_due"];
/// let words: Vec<Vec<u8>> = words.iter().map(|word| word.as_bytes().to_vec()).collect();
/// let issue = Issue::read(&words).unwrap();
/// assert_eq!(issue.label(), "mailer");
///
/// let kept = secret::digest(b"random");
/// let login = issue.login(b"default", &User::default_user(), kept, 1_000).unwrap();
/// assert_eq!(login.expires_at_ms(), Some(3_601_000));
/// assert!(login.allows("FLOW.CLAIM_DUE") && !login.allows("FLOW.GET"));
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Issue {
    ttl_ms: u64,
    /// How long after its issue it ends for good, if it may renew itself.
    max_ms: Option<u64>,
    label: String,
    types: Vec<Vec<u8>>,
    /// The keys and commands it would have, as a user with these rules.
    asked: User,
}

/// The time `seconds` names, in milliseconds, for option `TTL` or `MAX`.
///
/// # Errors
/// Anything but a whole number from 1 to [`MAX_TTL_SECONDS`].
pub fn lasting_ms(option: &str, seconds: &[u8]) -> Result<u64, String> {
    std::str::from_utf8(seconds)
        .ok()
        .filter(|text| text.bytes().all(|byte| byte.is_ascii_digit()))
        .and_then(|text| text.parse::<u64>().ok())
        .filter(|seconds| (1..=MAX_TTL_SECONDS).contains(seconds))
        .map(|seconds| seconds.saturating_mul(1_000))
        .ok_or_else(|| {
            format!("ERR {option} must be a number of seconds from 1 to {MAX_TTL_SECONDS}")
        })
}

/// When `login` ends, and its last end if it has one, as they are told:
/// neither is later than `issuer`, the end of who issued it.
///
/// ```
/// use wf_application::authorization::{Rule, User, issued};
///
/// let mut login = User::new();
/// login.apply(&[Rule::IssuedBy(b"scaler".to_vec()), Rule::ExpireAt(9_000)])?;
/// assert_eq!(issued::ends(&login, None), (9_000, None));
/// assert_eq!(issued::ends(&login, Some(5_000)), (5_000, None));
/// # Ok::<(), String>(())
/// ```
#[must_use]
pub fn ends(login: &User, issuer: Option<u64>) -> (u64, Option<u64>) {
    let within = |at: u64| issuer.map_or(at, |end| end.min(at));
    (
        within(login.expires_at_ms().unwrap_or(0)),
        login.renewals().map(|renewals| within(renewals.until_ms)),
    )
}

/// Keeps an option's value, the only one it may have.
fn once<T>(kept: &mut Option<T>, value: T, option: &str) -> Result<(), String> {
    match kept.replace(value) {
        None => Ok(()),
        Some(_) => Err(format!("ERR ACL ISSUE takes one {option}")),
    }
}

fn label(text: &[u8]) -> Result<String, String> {
    std::str::from_utf8(text)
        .ok()
        .filter(|text| (1..=MAX_LABEL_BYTES).contains(&text.len()))
        .filter(|text| {
            text.bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
        })
        .map(str::to_owned)
        .ok_or_else(|| {
            format!("ERR NAME must be 1 to {MAX_LABEL_BYTES} of the characters A-Z a-z 0-9 . _ -")
        })
}

fn flow_type(text: &[u8]) -> Result<Vec<u8>, String> {
    if text.is_empty() || text.len() > MAX_TYPE_BYTES {
        return Err(format!("ERR TYPE must be 1 to {MAX_TYPE_BYTES} bytes"));
    }
    Ok(text.to_vec())
}

/// A rule a temporary login may be given: keys and commands.
fn rule(text: &[u8]) -> Result<Rule, String> {
    let shown = || String::from_utf8_lossy(text).into_owned();
    match parse_rule(text)? {
        Rule::KeyPattern(_) if text.len() > MAX_PATTERN_BYTES => Err(format!(
            "ERR ACL ISSUE takes key rules of up to {MAX_PATTERN_BYTES} bytes"
        )),
        Rule::AllCommands => {
            Err("ERR ACL ISSUE does not take '+@all': name the commands or categories".to_owned())
        }
        rule @ (Rule::AllKeys
        | Rule::KeyPattern(_)
        | Rule::AddCategory(_)
        | Rule::RemoveCategory(_)
        | Rule::AddCommand(_)
        | Rule::RemoveCommand(_)) => Ok(rule),
        Rule::Issue(_) => Err(never(ISSUE)),
        _ => Err(format!(
            "ERR ACL ISSUE takes key patterns and commands, not '{}'",
            shown()
        )),
    }
}

/// The refusal of a command no temporary login may have.
fn never(command: &str) -> String {
    format!(
        "ERR a temporary login cannot have '{}'",
        rules::rule_name(command)
    )
}

impl Issue {
    /// Reads `TTL <seconds> [MAX <seconds>] [NAME <label>] [TYPE <type>]...
    /// <rules>...`, in any order, the rules as `ACL SETUSER` reads keys and
    /// commands.
    ///
    /// # Errors
    /// Which word is missing, given twice, or not one a temporary login may
    /// have.
    pub fn read(words: &[Vec<u8>]) -> Result<Self, String> {
        let (mut ttl, mut max, mut name) = (None, None, None);
        let (mut types, mut given) = (Vec::new(), Vec::new());
        let mut words = words.iter();
        while let Some(word) = words.next() {
            let mut value = |option: &str| {
                words
                    .next()
                    .ok_or_else(|| format!("ERR ACL ISSUE: {option} needs a value"))
            };
            if word.eq_ignore_ascii_case(b"TTL") {
                once(&mut ttl, lasting_ms("TTL", value("TTL")?)?, "TTL")?;
            } else if word.eq_ignore_ascii_case(b"MAX") {
                once(&mut max, lasting_ms("MAX", value("MAX")?)?, "MAX")?;
            } else if word.eq_ignore_ascii_case(b"NAME") {
                once(&mut name, label(value("NAME")?)?, "NAME")?;
            } else if word.eq_ignore_ascii_case(b"TYPE") {
                types.push(flow_type(value("TYPE")?)?);
            } else {
                given.push(rule(word)?);
            }
        }
        let mut asked = User::new();
        asked.apply(&given)?;
        if types.len() > MAX_LISTED || asked.keys_ref().patterns().len() > MAX_LISTED {
            return Err(format!(
                "ERR ACL ISSUE takes up to {MAX_LISTED} key patterns and {MAX_LISTED} types"
            ));
        }
        if asked.keys_ref() == &KeyRules::none() {
            return Err("ERR ACL ISSUE needs a key pattern, such as '~acme:*'".to_owned());
        }
        if asked.granted().next().is_none() {
            return Err("ERR ACL ISSUE needs a command, such as '+@worker'".to_owned());
        }
        if let Some(command) = asked.granted().find(|name| NEVER_A_LOGIN.contains(name)) {
            return Err(never(command));
        }
        let ttl_ms = ttl.ok_or("ERR ACL ISSUE needs TTL <seconds>")?;
        if max.is_some_and(|max_ms| max_ms < ttl_ms) {
            return Err("ERR MAX must be at least TTL".to_owned());
        }
        Ok(Self {
            ttl_ms,
            max_ms: max,
            label: name.unwrap_or_else(|| LABEL.to_owned()),
            types,
            asked,
        })
    }

    /// What the login's name starts with.
    #[must_use]
    pub fn label(&self) -> &str {
        &self.label
    }

    /// The login that user `name`, as `issuer` stands at `now_ms`, may issue
    /// for this: within its rights, and ending no later than it does.
    ///
    /// # Errors
    /// `NOPERM`: the issuer may not issue, or the first command or key it has
    /// no right to.
    pub fn login(
        &self,
        name: &[u8],
        issuer: &User,
        digest: String,
        now_ms: u64,
    ) -> Result<User, Refusal> {
        may_issue(name, issuer, now_ms)?;
        let shown = String::from_utf8_lossy(name);
        if let Some(command) = self.asked.granted().find(|command| !issuer.allows(command)) {
            return Err(Refusal::NoPerm(format!(
                "NOPERM user '{shown}' cannot give '{}', which it may not run itself",
                rules::rule_name(command)
            )));
        }
        self.asked
            .keys_ref()
            .lie_within(issuer.keys_ref())
            .map_err(|beyond| match beyond {
                Beyond::Outside(rule) => Refusal::NoPerm(format!(
                    "NOPERM user '{shown}' cannot give the keys '{rule}', which are not all its own"
                )),
                Beyond::Unknown(rule) => Refusal::NoPerm(format!(
                    "NOPERM the keys '{rule}' take too long to compare with those of user \
                     '{shown}': give fewer or simpler patterns"
                )),
            })?;
        let renewals = self.max_ms.map(|max_ms| Renewals {
            ttl_ms: self.ttl_ms,
            until_ms: now_ms.saturating_add(max_ms),
        });
        let ends = no_later(now_ms.saturating_add(self.ttl_ms), issuer.expires_at_ms());
        Ok(self
            .asked
            .clone()
            .issued(name, &self.types, digest, (ends, renewals)))
    }
}

/// `at`, or `end` if there is one and it is earlier.
fn no_later(at: u64, end: Option<u64>) -> u64 {
    end.map_or(at, |end| end.min(at))
}

/// When `login`, renewed for `ttl_ms` from `now_ms`, ends: no later than its
/// issuer or its own last end, and no earlier than it did. `ACL REVOKE` ends
/// one early; of two who renew it, the one who asks for less takes nothing
/// away.
#[must_use]
pub fn renewed(login: &User, issuer: &User, ttl_ms: u64, now_ms: u64) -> u64 {
    let last = login.renewals().map(|renewals| renewals.until_ms);
    let at = no_later(now_ms.saturating_add(ttl_ms), last);
    no_later(at, issuer.expires_at_ms()).max(login.expires_at_ms().unwrap_or(0))
}

/// How `login` of user `name`, as `issuer` stands at `now_ms`, may renew
/// itself.
///
/// # Errors
/// `NOPERM` for one issued without `MAX`, or whose issuer may no longer
/// issue: what it could not have issued today does not go on.
pub fn itself(login: &User, name: &[u8], issuer: &User, now_ms: u64) -> Result<Renewals, Refusal> {
    may_issue(name, issuer, now_ms)?;
    login.renewals().ok_or_else(|| {
        Refusal::NoPerm(
            "NOPERM this login was issued without MAX, so only its issuer renews it".to_owned(),
        )
    })
}

/// Whether user `name`, as `issuer` stands at `now_ms`, may issue temporary
/// logins.
///
/// # Errors
/// `NOPERM` for one who is off, expired, a temporary login itself, without
/// the right or without a name, which a login is kept with.
pub fn may_issue(name: &[u8], issuer: &User, now_ms: u64) -> Result<(), Refusal> {
    let may = issuer.active(now_ms) && issuer.issuer().is_none() && issuer.allows(ISSUE);
    if may && !name.is_empty() {
        return Ok(());
    }
    Err(Refusal::NoPerm(format!(
        "NOPERM user '{}' may not issue temporary logins",
        String::from_utf8_lossy(name)
    )))
}
