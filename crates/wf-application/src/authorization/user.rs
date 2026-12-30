//! One user, as Elixir's ACL keeps it (`Acl.new_user/0`,
//! `Acl.default_user/0`), kept and read back as its canonical rules, the
//! line `ACL LIST` shows.

use std::collections::BTreeSet;

use std::sync::Arc;

use super::pattern::{KeyRules, MAX_PATTERNS};
use super::rules::{ISSUE, RENEW, Rule, all_commands, category};

mod stored;

/// The commands a user may run before its denials.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Commands {
    All,
    Only(BTreeSet<String>),
}

/// What a user is that was issued (ADR-062).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Login {
    issuer: Vec<u8>,
    /// The Flow types it may name; none for every type.
    types: Vec<Vec<u8>>,
    renewals: Option<Renewals>,
}

/// How a temporary login that was issued with `MAX` may renew itself, and
/// until when anyone may (ADR-062).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Renewals {
    /// How long one renewal of its own lasts at most, in milliseconds.
    pub ttl_ms: u64,
    /// Its last end: no renewal goes past it.
    pub until_ms: u64,
}

/// What no temporary login may run, whatever its rules: what these make
/// outlives it, or is more than it.
pub(super) const NEVER_A_LOGIN: [&str; 4] = [ISSUE, "ACL.DELUSER", "ACL.LOAD", "ACL.SETUSER"];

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
    /// Whether the user may issue temporary logins, where a rule said so;
    /// who may run `ACL SETUSER` may otherwise.
    issue: Option<bool>,
    login: Option<Box<Login>>,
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
            issue: None,
            login: None,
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
            issue: None,
            login: None,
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

    /// When the user expires, if it does.
    #[must_use]
    pub const fn expires_at_ms(&self) -> Option<u64> {
        self.expires_at_ms
    }

    pub(super) fn is_all_unrestricted(&self) -> bool {
        matches!(self.commands, Commands::All)
            && self.denied.is_empty()
            && self.issue != Some(false)
            && self.login.is_none()
    }

    /// Whether the user's rules say what releases before temporary logins
    /// cannot read (ADR-062): it is one, or is named the right to issue them.
    #[must_use]
    pub const fn tells_of_logins(&self) -> bool {
        self.login.is_some() || self.issue.is_some()
    }

    /// Who issued this temporary login (ADR-062); `None` for a user.
    #[must_use]
    pub fn issuer(&self) -> Option<&[u8]> {
        self.login.as_ref().map(|login| login.issuer.as_slice())
    }

    /// The Flow types this temporary login may name; none for every type.
    pub(super) fn types(&self) -> &[Vec<u8>] {
        self.login.as_ref().map_or(&[], |login| &login.types)
    }

    /// How this temporary login may renew itself; `None` for one that only
    /// its issuer renews, and for a user.
    #[must_use]
    pub fn renewals(&self) -> Option<Renewals> {
        self.login.as_ref()?.renewals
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
    /// or off, and expiry. A temporary login that is renewed stays the same.
    #[must_use]
    pub fn same_credentials(&self, other: &Self) -> bool {
        self.enabled == other.enabled
            && self.password == other.password
            && self.login == other.login
            && (self.login.is_some() || self.expires_at_ms == other.expires_at_ms)
    }

    /// Whether `other` may do what this user may, for as long: only their
    /// passwords may differ.
    pub(super) fn same_rights(&self, other: &Self) -> bool {
        let Self {
            enabled,
            password: _,
            commands,
            denied,
            keys,
            all_channels,
            expires_at_ms,
            issue,
            login,
        } = self;
        *enabled == other.enabled
            && *commands == other.commands
            && *denied == other.denied
            && *keys == other.keys
            && *all_channels == other.all_channels
            && *expires_at_ms == other.expires_at_ms
            && *issue == other.issue
            && *login == other.login
    }

    /// The keys the user may touch (ADR-030 step 3).
    #[must_use]
    pub fn key_rules(&self) -> KeyRules {
        self.keys.clone()
    }

    /// Whether the user may run `command`, upper case as Elixir names it.
    #[must_use]
    pub fn allows(&self, command: &str) -> bool {
        if self.login.is_some() && NEVER_A_LOGIN.contains(&command) {
            return false;
        }
        // Who issues logins renews them; a login renews at most itself.
        if command == RENEW && self.login.is_some() {
            return self.renewals().is_some();
        }
        if [ISSUE, RENEW].contains(&command) {
            return self.issue.unwrap_or_else(|| self.is_granted("ACL.SETUSER"));
        }
        self.is_granted(command)
    }

    /// Whether the rules on commands take `command`.
    fn is_granted(&self, command: &str) -> bool {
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
            Rule::Issue(may) => self.issue = Some(*may),
            Rule::IssuedBy(issuer) => {
                self.login.get_or_insert_default().issuer.clone_from(issuer);
            }
            Rule::Type(flow_type) => {
                self.login
                    .get_or_insert_default()
                    .types
                    .push(flow_type.clone());
            }
            Rule::Renews(renewals) => {
                self.login.get_or_insert_default().renewals = Some(*renewals);
            }
        }
        Ok(())
    }

    fn set_commands(&mut self, commands: Commands) {
        self.commands = commands;
        self.denied.clear();
        self.issue = None;
    }

    /// The commands the user may run, of those the categories name.
    pub(super) fn granted(&self) -> impl Iterator<Item = &str> {
        let (all, only) = match &self.commands {
            Commands::All => (Some(all_commands()), None),
            Commands::Only(allowed) => (None, Some(allowed)),
        };
        all.into_iter()
            .flatten()
            .copied()
            .chain(only.into_iter().flatten().map(String::as_str))
            .filter(|command| !self.denied.contains(*command))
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

    /// This user as a temporary login of `issuer` (ADR-062), on until
    /// `expires_at_ms` for who has the secret `digest` is of.
    pub(super) fn issued(
        self,
        issuer: &[u8],
        types: &[Vec<u8>],
        digest: String,
        (expires_at_ms, renewals): (u64, Option<Renewals>),
    ) -> Self {
        Self {
            enabled: true,
            password: Some(digest),
            expires_at_ms: Some(expires_at_ms),
            login: Some(Box::new(Login {
                issuer: issuer.to_vec(),
                types: types.to_vec(),
                renewals,
            })),
            ..self
        }
    }

    /// The same temporary login until `expires_at_ms`.
    #[must_use]
    pub fn until(self, expires_at_ms: u64) -> Self {
        Self {
            expires_at_ms: Some(expires_at_ms),
            ..self
        }
    }
}
