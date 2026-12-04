//! `ACL SETUSER` rules, read as Elixir's `Acl.Rules` reads them, with
//! Elixir's refusals; what the node cannot enforce is refused too.

use std::collections::BTreeSet;
use std::sync::OnceLock;

use super::categories::CATEGORIES;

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

/// The commands of category `name` (upper case), `ALL` among them.
pub(super) fn category(name: &str) -> Option<(&'static str, Vec<&'static str>)> {
    if name == "ALL" {
        return Some(("ALL", all_commands().iter().copied().collect()));
    }
    CATEGORIES
        .iter()
        .find(|(category, _)| *category == name)
        .map(|(category, commands)| (*category, commands.split_ascii_whitespace().collect()))
}

fn refused(rule: &str, why: &str) -> String {
    format!("ERR Error in ACL SETUSER modifier '{rule}': {why}")
}

/// A `+command` or `-command` rule's command, as Elixir names it.
fn command(rule: &str, name: &str) -> Result<String, String> {
    let upper = name.to_ascii_uppercase().replace('|', ".");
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
/// password too long, or a key or channel pattern but `*`, in Elixir's
/// words where it has them.
pub fn parse_rule(text: &[u8]) -> Result<Rule, String> {
    if let Some(password) = text.strip_prefix(b">") {
        if password.len() > MAX_PASSWORD_BYTES {
            return Err(format!(
                "ERR ACL password exceeds {MAX_PASSWORD_BYTES} bytes"
            ));
        }
        return Ok(Rule::Password(password.to_vec()));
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
        "allkeys" | "~*" => Rule::AllKeys,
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
    if rule.starts_with('~') || rule.starts_with('%') || rule.starts_with('&') {
        return Err(refused(
            rule,
            "key patterns other than '*' are not supported by this node",
        ));
    }
    if let Some(name) = rule.strip_prefix('+') {
        return command(rule, name).map(Rule::AddCommand);
    }
    if let Some(name) = rule.strip_prefix('-') {
        return command(rule, name).map(Rule::RemoveCommand);
    }
    Err(refused(rule, "Syntax error"))
}
