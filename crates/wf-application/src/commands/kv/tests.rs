//! Key-value commands decided over an in-memory key map (ADR-036), with the
//! cases of Elixir's `strings_test`, `strings_extended_test`,
//! `strings_incr_test`, `expiry_test`, `redis_compat_*` and
//! `commands_edge_cases_*` suites that concern string keys.

use std::collections::BTreeMap;

use super::decide::{Keys, decide};
use super::{Change, Entry, KvCommand, Value, native, text};
use crate::commands::flow::Term;
use crate::commands::queue::ServiceError;

mod commands;
mod expiry;
mod keys;
mod native_payloads;
mod strings;
mod text_parse;

/// A time well past the epoch, in ms.
pub(super) const NOW: u64 = 1_700_000_000_000;

/// Keys as a shard keeps them, applying each decision's changes.
pub(super) struct Store {
    entries: BTreeMap<Vec<u8>, Entry>,
    pub(super) now: u64,
}

impl Keys for Store {
    fn entry(&self, key: &[u8]) -> Option<&Entry> {
        self.entries.get(key)
    }
}

impl Store {
    pub(super) fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
            now: NOW,
        }
    }

    pub(super) fn apply(&mut self, changes: &[Change]) {
        for change in changes {
            match change {
                Change::Set {
                    key,
                    value,
                    expires_at,
                } => {
                    self.entries.insert(
                        key.clone(),
                        Entry {
                            value: value.clone(),
                            expires_at: *expires_at,
                        },
                    );
                }
                Change::Remove { key } => {
                    self.entries.remove(key);
                }
                Change::Expiry { key, expires_at } => self.expire(key, *expires_at),
            }
        }
    }

    fn expire(&mut self, key: &[u8], expires_at: Option<u64>) {
        if let Some(entry) = self.entries.get_mut(key) {
            entry.expires_at = expires_at;
        }
    }

    /// Decides `command` now and applies its changes.
    pub(super) fn exec(&mut self, command: &KvCommand) -> Answer {
        match decide(command, self.now, self) {
            Ok(decided) => {
                self.apply(&decided.changes);
                reply(decided.reply)
            }
            Err(error) => Answer::Refused(error),
        }
    }

    /// Runs a text command: its name, then its arguments.
    pub(super) fn run(&mut self, words: &[&str]) -> Answer {
        let Some((name, args)) = words.split_first() else {
            return Answer::Refused(ServiceError::Unavailable);
        };
        let args: Vec<Term> = args.iter().map(|arg| bin(arg)).collect();
        match text::parse(&name.to_ascii_uppercase(), &args) {
            Ok(command) => self.exec(&command),
            Err(error) => Answer::Refused(error),
        }
    }

    /// Runs a native command with its payload map.
    pub(super) fn native(&mut self, name: &str, fields: Vec<(&str, Term)>) -> Answer {
        match native::parse(name, &payload(fields)) {
            Ok(command) => self.exec(&command),
            Err(error) => Answer::Refused(error),
        }
    }

    /// The stored entry, expired or not.
    pub(super) fn stored(&self, key: &str) -> Option<&Entry> {
        self.entries.get(key.as_bytes())
    }

    /// Stores `value` under `key`, expiring `ttl` ms from now if given.
    pub(super) fn put(&mut self, key: &str, value: &str, ttl: Option<u64>) {
        self.entries.insert(
            key.as_bytes().to_vec(),
            Entry {
                value: Value::bytes(value.as_bytes().to_vec()),
                expires_at: ttl.map(|ttl| self.now + ttl),
            },
        );
    }
}

pub(super) fn bin(text: &str) -> Term {
    Term::Bin(text.as_bytes().to_vec())
}

/// What a command answered, or why it was refused.
#[derive(Debug, PartialEq)]
pub(super) enum Answer {
    Reply(Term),
    Refused(ServiceError),
}

impl From<Result<Term, ServiceError>> for Answer {
    fn from(result: Result<Term, ServiceError>) -> Self {
        match result {
            Ok(term) => Self::Reply(term),
            Err(error) => Self::Refused(error),
        }
    }
}

pub(super) const fn reply(term: Term) -> Answer {
    Answer::Reply(term)
}

pub(super) fn ok() -> Answer {
    reply(bin("OK"))
}

pub(super) const fn int(value: i64) -> Answer {
    reply(Term::Int(value))
}

pub(super) fn value(text: &str) -> Answer {
    reply(bin(text))
}

pub(super) const fn nil() -> Answer {
    reply(Term::Nil)
}

pub(super) fn refused(text: &str) -> Answer {
    Answer::Refused(ServiceError::Rejected(text.to_owned()))
}

pub(super) fn bad(text: &str) -> Answer {
    Answer::Refused(ServiceError::BadRequest(text.to_owned()))
}

pub(super) fn payload(fields: Vec<(&str, Term)>) -> Term {
    Term::Map(
        fields
            .into_iter()
            .map(|(name, value)| (name.as_bytes().to_vec(), value))
            .collect(),
    )
}
