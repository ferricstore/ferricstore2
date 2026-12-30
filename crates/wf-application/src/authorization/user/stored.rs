//! A user as it is kept and shown: its canonical rules.

use std::collections::BTreeSet;

use super::super::categories::WORKER;
use super::super::pattern::{KeyPattern, KeyRules};
use super::super::rules::{parse_kept, rule_name};
use super::super::{base64url, secret};
use super::{Commands, Renewals, User};

impl User {
    /// The canonical rules, in the order Elixir's formatter writes them: on
    /// or off, expiry, password, keys, channels, commands. A temporary
    /// login's issuer, renewals and types follow its digest.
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
        if let Some(login) = &self.login {
            rules.push(format!("issuedby:b{}", base64url::encode(&login.issuer)));
            if let Some(Renewals { ttl_ms, until_ms }) = login.renewals {
                rules.push(format!("renews:{ttl_ms}:{until_ms}"));
            }
            rules.extend(
                login
                    .types
                    .iter()
                    .map(|flow_type| format!("type:b{}", base64url::encode(flow_type))),
            );
        }
        self.key_words(&mut rules);
        rules.push(
            if self.all_channels {
                "&*"
            } else {
                "resetchannels"
            }
            .to_owned(),
        );
        self.command_words(&mut rules);
        rules.join(" ")
    }

    fn key_words(&self, rules: &mut Vec<String>) {
        match &self.keys {
            KeyRules::Patterns(patterns) if !patterns.is_empty() => {
                rules.extend(patterns.iter().map(KeyPattern::token));
            }
            KeyRules::Patterns(_) => rules.push("resetkeys".to_owned()),
            KeyRules::All => rules.push("~*".to_owned()),
        }
    }

    fn command_words(&self, rules: &mut Vec<String>) {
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
        if let Some(may) = self.issue {
            rules.push(if may { "+acl|issue" } else { "-acl|issue" }.to_owned());
        }
    }

    /// What a temporary login was given, as `ACL ISSUED` tells it: its types,
    /// keys and commands, those of `@worker` by that name.
    #[must_use]
    pub fn given(&self) -> String {
        let mut rules: Vec<String> = self
            .types()
            .iter()
            .map(|flow_type| format!("type {}", String::from_utf8_lossy(flow_type)))
            .collect();
        self.key_words(&mut rules);
        let worker: BTreeSet<&str> = WORKER.1.split_ascii_whitespace().collect();
        let mut commands: BTreeSet<&str> = self.granted().collect();
        if commands.is_superset(&worker) {
            rules.push("+@worker".to_owned());
            commands.retain(|command| !worker.contains(command));
        }
        rules.extend(
            commands
                .iter()
                .map(|command| format!("+{}", rule_name(command))),
        );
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
        user.whole()
    }

    /// Refuses half a temporary login: one with no end or no digest, or a
    /// digest that is no login's.
    fn whole(self) -> Result<Self, String> {
        let digest = self.password.as_deref().is_some_and(secret::is_digest);
        let complete = match &self.login {
            Some(login) => digest && self.expires_at_ms.is_some() && !login.issuer.is_empty(),
            None => !digest,
        };
        if complete {
            Ok(self)
        } else {
            Err("ERR incomplete temporary login".to_owned())
        }
    }

    /// The user's `ACL LIST` line.
    #[must_use]
    pub fn describe(&self, name: &[u8]) -> String {
        format!("user {} {}", String::from_utf8_lossy(name), self.rules())
    }
}
