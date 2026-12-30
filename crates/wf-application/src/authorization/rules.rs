//! `ACL SETUSER` rules, read as Elixir's `Acl.Rules` reads them, with
//! Elixir's refusals; what the node cannot enforce is refused too.

use std::collections::BTreeSet;
use std::sync::OnceLock;

use super::categories::{CATEGORIES, WORKER};
use super::pattern::{self, Grant, KeyPattern, MAX_PATTERN_BYTES};
use super::user::Renewals;
use super::{base64url, secret};

/// The longest password a rule may carry, as Elixir's.
const MAX_PASSWORD_BYTES: usize = 4_096;
/// The latest expiry a user may have, in milliseconds (year 9999).
const MAX_EXPIRY_MS: u64 = 253_402_300_799_999;
/// The hash format a stored password has.
const HASH_PREFIX: &str = "pbkdf2-sha256$";

/// One `ACL SETUSER` rule.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Rule {
    /// `on`.
    On,
    /// `off`.
    Off,
    /// `>password`: hashed before a shard applies it.
    Password(Vec<u8>),
    /// `#hash`: a stored hash in Elixir's format.
    Hash(String),
    /// `nopass` or `resetpass`.
    NoPass,
    /// `reset`: off, no password, no commands, keys or channels.
    Reset,
    /// `allcommands` or `+@all`.
    AllCommands,
    /// `nocommands` or `-@all`.
    NoCommands,
    /// `+@category`, by Elixir's upper-case name.
    AddCategory(&'static str),
    /// `-@category`.
    RemoveCategory(&'static str),
    /// `+command`, upper case, `|` read as `.`.
    AddCommand(String),
    /// `-command`.
    RemoveCommand(String),
    /// `allkeys` or `~*`.
    AllKeys,
    /// `~glob`, `%R~glob` or `%W~glob` (ADR-030 step 3).
    KeyPattern(KeyPattern),
    /// `resetkeys`.
    ResetKeys,
    /// `allchannels` or `&*`.
    AllChannels,
    /// `resetchannels`.
    ResetChannels,
    /// `expireat:<ms>`.
    ExpireAt(u64),
    /// `persist`.
    Persist,
    /// `+acl|issue` or `-acl|issue`: whether the user may issue temporary
    /// logins (ADR-062), whatever its right to `ACL SETUSER`.
    Issue(bool),
    /// `issuedby:b<name>`: a temporary login, and who issued it. Only a kept
    /// user names it.
    IssuedBy(Vec<u8>),
    /// `renews:<ms>:<ms>`: how long a temporary login may renew itself at a
    /// time, and its last end. Only a kept user names it.
    Renews(Renewals),
    /// `type:b<type>`: a type a temporary login may name. Only a kept user
    /// names it.
    Type(Vec<u8>),
}

/// Every command a category names: `ALL`.
pub(super) fn all_commands() -> &'static BTreeSet<&'static str> {
    static ALL: OnceLock<BTreeSet<&'static str>> = OnceLock::new();
    ALL.get_or_init(|| {
        CATEGORIES
            .iter()
            .flat_map(|(_, commands)| commands.split_ascii_whitespace())
            .collect()
    })
}

/// The commands of category `name` (upper case), `ALL` and `WORKER` (this
/// server's own, ADR-062) among them.
pub(super) fn category(name: &str) -> Option<(&'static str, Vec<&'static str>)> {
    if name == "ALL" {
        return Some(("ALL", all_commands().iter().copied().collect()));
    }
    CATEGORIES
        .iter()
        .chain(std::iter::once(&WORKER))
        .find(|(category, _)| *category == name)
        .map(|(category, commands)| (*category, commands.split_ascii_whitespace().collect()))
}

fn refused(rule: &str, why: &str) -> String {
    format!("ERR Error in ACL SETUSER modifier '{rule}': {why}")
}

/// The right to issue temporary logins, as a command is named. It is no
/// command of the categories: a user kept before it follows the right to
/// `ACL SETUSER`.
pub(super) const ISSUE: &str = "ACL.ISSUE";

/// The right to renew a temporary login. No rule names it: who may issue has
/// it, and a login has it for itself when it was issued with `MAX`.
pub(super) const RENEW: &str = "ACL.RENEW";

/// A `+command` or `-command` rule.
fn command_rule(rule: &str, name: &str, add: bool) -> Result<Rule, String> {
    if canonical(name) == ISSUE {
        return Ok(Rule::Issue(add));
    }
    let command = command(rule, name)?;
    Ok(if add {
        Rule::AddCommand(command)
    } else {
        Rule::RemoveCommand(command)
    })
}

/// A command's name as the categories write it.
fn canonical(name: &str) -> String {
    name.to_ascii_uppercase().replace('|', ".")
}

/// A `+command` or `-command` rule's command, as Elixir names it.
fn command(rule: &str, name: &str) -> Result<String, String> {
    let upper = canonical(name);
    if all_commands().contains(upper.as_str()) {
        Ok(upper)
    } else {
        Err(refused(rule, &format!("Unknown command '{name}'")))
    }
}

fn category_rule(rule: &str, name: &str) -> Result<&'static str, String> {
    category(&name.to_ascii_uppercase())
        .map(|(category, _)| category)
        .ok_or_else(|| refused(rule, &format!("Unknown command category '{name}'")))
}

fn hash(rule: &str, hash: &str) -> Result<Rule, String> {
    let parts: Vec<&str> = hash.split('$').collect();
    let iterations = parts.get(1).and_then(|count| count.parse::<u32>().ok());
    if hash.starts_with(HASH_PREFIX)
        && parts.len() == 4
        && iterations.is_some_and(|count| count > 0)
    {
        Ok(Rule::Hash(hash.to_owned()))
    } else {
        Err(refused(rule, "The password hash must be pbkdf2-sha256"))
    }
}

/// The rule `text` names.
///
/// # Errors
/// An unknown rule, category or command, a malformed hash or expiry, a
/// password or key pattern too long, or a channel pattern but `*`, in
/// Elixir's words where it has them.
pub fn parse_rule(text: &[u8]) -> Result<Rule, String> {
    if let Some(password) = text.strip_prefix(b">") {
        if password.len() > MAX_PASSWORD_BYTES {
            return Err(format!(
                "ERR ACL password exceeds {MAX_PASSWORD_BYTES} bytes"
            ));
        }
        return Ok(Rule::Password(password.to_vec()));
    }
    if let Some((grant, glob)) = key_rule(text) {
        let glob = std::str::from_utf8(glob)
            .map_err(|_| "ERR ACL key pattern must be valid UTF-8".to_owned())?;
        if glob.len() > MAX_PATTERN_BYTES {
            return Err(format!(
                "ERR ACL key pattern exceeds {MAX_PATTERN_BYTES} bytes"
            ));
        }
        return Ok(if grant == Grant::ReadWrite && glob == "*" {
            Rule::AllKeys
        } else {
            Rule::KeyPattern(KeyPattern::new(glob.to_owned(), grant))
        });
    }
    let rule =
        std::str::from_utf8(text).map_err(|_| "ERR ACL rule must be valid UTF-8".to_owned())?;
    Ok(match rule.to_ascii_lowercase().as_str() {
        "on" => Rule::On,
        "off" => Rule::Off,
        "nopass" | "resetpass" => Rule::NoPass,
        "reset" => Rule::Reset,
        "allcommands" | "+@all" => Rule::AllCommands,
        "nocommands" | "-@all" => Rule::NoCommands,
        "allkeys" => Rule::AllKeys,
        "resetkeys" => Rule::ResetKeys,
        "allchannels" | "&*" => Rule::AllChannels,
        "resetchannels" => Rule::ResetChannels,
        "persist" => Rule::Persist,
        _ => return other(rule),
    })
}

/// The rules that carry a value.
fn other(rule: &str) -> Result<Rule, String> {
    if let Some(value) = rule.strip_prefix("#") {
        return hash(rule, value);
    }
    if let Some(value) = rule.strip_prefix("expireat:") {
        return value
            .parse::<u64>()
            .ok()
            .filter(|at| *at <= MAX_EXPIRY_MS)
            .map(Rule::ExpireAt)
            .ok_or_else(|| refused(rule, "Invalid expiry"));
    }
    if let Some(name) = rule.strip_prefix("+@") {
        return category_rule(rule, name).map(Rule::AddCategory);
    }
    if let Some(name) = rule.strip_prefix("-@") {
        return category_rule(rule, name).map(Rule::RemoveCategory);
    }
    if rule.starts_with('&') {
        return Err(refused(
            rule,
            "channel patterns other than '*' are not supported by this node",
        ));
    }
    if let Some(name) = rule.strip_prefix('+') {
        return command_rule(rule, name, true);
    }
    if let Some(name) = rule.strip_prefix('-') {
        return command_rule(rule, name, false);
    }
    Err(refused(rule, "Syntax error"))
}

/// A key pattern rule's grant and glob.
fn key_rule(text: &[u8]) -> Option<(Grant, &[u8])> {
    [
        (b"%R~".as_slice(), Grant::Read),
        (b"%W~".as_slice(), Grant::Write),
        (b"~".as_slice(), Grant::ReadWrite),
    ]
    .into_iter()
    .find_map(|(prefix, grant)| text.strip_prefix(prefix).map(|glob| (grant, glob)))
}

/// The two times of `renews:<ttl>:<until>`.
fn renewals(times: &str) -> Option<Renewals> {
    let time = |text: &str| text.parse().ok().filter(|ms| *ms <= MAX_EXPIRY_MS);
    let (ttl_ms, until_ms) = times.split_once(':')?;
    Some(Renewals {
        ttl_ms: time(ttl_ms)?,
        until_ms: time(until_ms)?,
    })
}

/// A word only a kept temporary login has (ADR-062): its digest, its issuer,
/// how it renews itself or a type.
fn login_rule(text: &str) -> Option<Result<Rule, String>> {
    if let Some(hash) = text
        .strip_prefix('#')
        .filter(|hash| secret::is_digest(hash))
    {
        return Some(Ok(Rule::Hash(hash.to_owned())));
    }
    let invalid = || format!("ERR invalid rule of a temporary login '{text}'");
    let named = |encoded: &str| {
        encoded
            .strip_prefix('b')
            .and_then(base64url::decode)
            .ok_or_else(invalid)
    };
    if let Some(issuer) = text.strip_prefix("issuedby:") {
        return Some(named(issuer).map(Rule::IssuedBy));
    }
    if let Some(times) = text.strip_prefix("renews:") {
        return Some(renewals(times).map(Rule::Renews).ok_or_else(invalid));
    }
    text.strip_prefix("type:")
        .map(|flow_type| named(flow_type).map(Rule::Type))
}

/// Whether only a temporary login has `rule`.
pub(super) fn is_of_a_login(rule: &Rule) -> bool {
    match rule {
        Rule::IssuedBy(_) | Rule::Renews(_) | Rule::Type(_) => true,
        Rule::Hash(hash) => secret::is_digest(hash),
        _ => false,
    }
}

/// A rule as a kept user or the users' file writes it: as [`parse_rule`]
/// reads it, a key pattern encoded as Elixir's formatter encodes one that is
/// not one plain word, or a word of a temporary login.
///
/// # Errors
/// As [`parse_rule`], or an encoded pattern that does not decode.
pub(super) fn parse_kept(text: &[u8]) -> Result<Rule, String> {
    let plain = std::str::from_utf8(text).ok();
    if let Some(rule) = plain.and_then(login_rule) {
        return rule;
    }
    match plain.and_then(pattern::decode) {
        Some(decoded) => parse_rule(decoded?.as_bytes()),
        None => parse_rule(text),
    }
}

/// A command as a rule names it, as Elixir's
/// `format_acl_command_rule_name`: lower case, an `ACL` or `CLIENT`
/// subcommand after `|`.
pub(super) fn rule_name(command: &str) -> String {
    match command.split_once('.') {
        Some((parent @ ("ACL" | "CLIENT"), subcommand)) => format!(
            "{}|{}",
            parent.to_ascii_lowercase(),
            subcommand.to_ascii_lowercase()
        ),
        _ => command.to_ascii_lowercase(),
    }
}
