//! One user, as Elixir's ACL keeps it (`Acl.new_user/0`,
//! `Acl.default_user/0`), kept and read back as its canonical rules, the
//! line `ACL LIST` shows.

use std::collections::BTreeSet;

use std::sync::Arc;

use super::pattern::{KeyRules, MAX_PATTERNS};
use super::rules::{Rule, category, parse_kept};

/// The commands a user may run before its denials.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Commands {
    All,
    Only(BTreeSet<String>),
}

/// A user.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct User {
    enabled: bool,
    password: Option<String>,
    commands: Commands,
    denied: BTreeSet<String>,
    keys: KeyRules,
    all_channels: bool,
    expires_at_ms: Option<u64>,
}

impl Default for User {
    fn default() -> Self {
        Self::new()
    }
}

impl User {
    /// A user `ACL SETUSER` makes: off, no password, no commands, keys or
    /// channels.
    #[must_use]
    pub fn new() -> Self {
        Self {
            enabled: false,
            password: None,
            commands: Commands::Only(BTreeSet::new()),
            denied: BTreeSet::new(),
            keys: KeyRules::none(),
            all_channels: false,
            expires_at_ms: None,
        }
    }

    /// The `default` user before any change: on, no password, every
    /// command, key and channel.
    #[must_use]
    pub const fn default_user() -> Self {
        Self {
            enabled: true,
            password: None,
            commands: Commands::All,
            denied: BTreeSet::new(),
            keys: KeyRules::All,
            all_channels: true,
            expires_at_ms: None,
        }
    }

    /// Whether the user is on.
    #[must_use]
    pub const fn enabled(&self) -> bool {
        self.enabled
    }

    /// Whether the user is on and not expired at `now_ms`.
    #[must_use]
    pub fn active(&self, now_ms: u64) -> bool {
        self.enabled && self.expires_at_ms.is_none_or(|at| now_ms < at)
    }

    pub(super) const fn expires_at_ms(&self) -> Option<u64> {
        self.expires_at_ms
    }

    pub(super) fn is_all_unrestricted(&self) -> bool {
        matches!(self.commands, Commands::All) && self.denied.is_empty()
    }

    pub(super) const fn keys_ref(&self) -> &KeyRules {
        &self.keys
    }

    /// The stored password hash, if any.
    #[must_use]
    pub fn password(&self) -> Option<&str> {
        self.password.as_deref()
    }

    /// Whether `other` signs in as this user does: the same password, on
    /// or off, and expiry.
    #[must_use]
    pub fn same_credentials(&self, other: &Self) -> bool {
        self.enabled == other.enabled
            && self.password == other.password
            && self.expires_at_ms == other.expires_at_ms
    }

    /// The keys the user may touch (ADR-030 step 3).
    #[must_use]
    pub fn key_rules(&self) -> KeyRules {
        self.keys.clone()
    }

    /// Whether the user may run `command`, upper case as Elixir names it.
    #[must_use]
    pub fn allows(&self, command: &str) -> bool {
        !self.denied.contains(command)
            && match &self.commands {
                Commands::All => true,
                Commands::Only(allowed) => allowed.contains(command),
            }
    }

    /// Applies `rules` in order.
    ///
    /// # Errors
    /// A password rule not yet hashed (a shard keeps hashes only), or more
    /// key patterns than Elixir keeps.
    pub fn apply(&mut self, rules: &[Rule]) -> Result<(), String> {
        for rule in rules {
            self.apply_one(rule)?;
        }
        if self.keys.patterns().len() > MAX_PATTERNS {
            return Err(format!(
                "ERR ACL rules contain more than {MAX_PATTERNS} key patterns"
            ));
        }
        Ok(())
    }

    fn apply_one(&mut self, rule: &Rule) -> Result<(), String> {
        match rule {
            Rule::On => self.enabled = true,
            Rule::Off => self.enabled = false,
            Rule::Password(_) => {
                return Err("ERR ACL password must be hashed before it is kept".to_owned());
            }
            Rule::Hash(hash) => self.password = Some(hash.clone()),
            Rule::NoPass => self.password = None,
            Rule::Reset => {
                *self = Self {
                    expires_at_ms: self.expires_at_ms,
                    ..Self::new()
                };
            }
            Rule::AllCommands => self.set_commands(Commands::All),
            Rule::NoCommands => self.set_commands(Commands::Only(BTreeSet::new())),
            Rule::AddCategory(name) => self.category(name, true),
            Rule::RemoveCategory(name) => self.category(name, false),
            Rule::AddCommand(command) => self.command(command, true),
            Rule::RemoveCommand(command) => self.command(command, false),
            Rule::AllKeys => self.keys = KeyRules::All,
            Rule::ResetKeys => self.keys = KeyRules::none(),
            // A pattern after every key narrows to the patterns, as Elixir's.
            Rule::KeyPattern(pattern) => match &mut self.keys {
                KeyRules::All => self.keys = KeyRules::Patterns(Arc::new(vec![pattern.clone()])),
                KeyRules::Patterns(patterns) => Arc::make_mut(patterns).push(pattern.clone()),
            },
            Rule::AllChannels => self.all_channels = true,
            Rule::ResetChannels => self.all_channels = false,
            Rule::ExpireAt(at) => self.expires_at_ms = Some(*at),
            Rule::Persist => self.expires_at_ms = None,
        }
        Ok(())
    }

    fn set_commands(&mut self, commands: Commands) {
        self.commands = commands;
        self.denied.clear();
    }

    fn category(&mut self, name: &str, add: bool) {
        let Some((_, commands)) = category(name) else {
            return;
        };
        for command in commands {
            self.command(command, add);
        }
    }

    /// Grants or takes away one command: under all commands a denial,
    /// under a set a member.
    fn command(&mut self, command: &str, add: bool) {
        match (&mut self.commands, add) {
            (Commands::All, true) => {
                self.denied.remove(command);
            }
            (Commands::All, false) => {
                self.denied.insert(command.to_owned());
            }
            (Commands::Only(allowed), true) => {
                allowed.insert(command.to_owned());
            }
            (Commands::Only(allowed), false) => {
                allowed.remove(command);
            }
        }
    }

    /// The canonical rules, in the order Elixir's formatter writes them: on
    /// or off, expiry, password, keys, channels, commands.
    fn rules(&self) -> String {
        let mut rules = vec![if self.enabled { "on" } else { "off" }.to_owned()];
        if let Some(at) = self.expires_at_ms {
            rules.push(format!("expireat:{at}"));
        }
        rules.push(
            self.password
                .as_ref()
                .map_or_else(|| "nopass".to_owned(), |hash| format!("#{hash}")),
        );
        match &self.keys {
            KeyRules::Patterns(patterns) if !patterns.is_empty() => {
                rules.extend(patterns.iter().map(super::KeyPattern::token));
            }
            KeyRules::Patterns(_) => rules.push("resetkeys".to_owned()),
            KeyRules::All => rules.push("~*".to_owned()),
        }
        rules.push(
            if self.all_channels {
                "&*"
            } else {
                "resetchannels"
            }
            .to_owned(),
        );
        match &self.commands {
            Commands::All => {
                rules.push("+@all".to_owned());
                rules.extend(
                    self.denied
                        .iter()
                        .map(|command| format!("-{}", rule_name(command))),
                );
            }
            Commands::Only(allowed) => {
                rules.push("-@all".to_owned());
                rules.extend(
                    allowed
                        .iter()
                        .map(|command| format!("+{}", rule_name(command))),
                );
            }
        }
        rules.join(" ")
    }

    /// The stored form: the canonical rules.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        self.rules().into_bytes()
    }

    /// The user a stored form names.
    ///
    /// # Errors
    /// A stored form that is not rules a user holds.
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let rules = bytes
            .split(|byte| *byte == b' ')
            .filter(|rule| !rule.is_empty())
            .map(parse_kept)
            .collect::<Result<Vec<_>, _>>()?;
        let mut user = Self::new();
        user.apply(&rules)?;
        Ok(user)
    }

    /// The user's `ACL LIST` line.
    #[must_use]
    pub fn describe(&self, name: &[u8]) -> String {
        format!("user {} {}", String::from_utf8_lossy(name), self.rules())
    }
}

/// A command as a rule names it, as Elixir's
/// `format_acl_command_rule_name`: lower case, an `ACL` or `CLIENT`
/// subcommand after `|`.
fn rule_name(command: &str) -> String {
    match command.split_once('.') {
        Some((parent @ ("ACL" | "CLIENT"), subcommand)) => format!(
            "{}|{}",
            parent.to_ascii_lowercase(),
            subcommand.to_ascii_lowercase()
        ),
        _ => command.to_ascii_lowercase(),
    }
}
