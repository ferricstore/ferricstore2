//! Key-value string and expiry commands (ADR-036).
//!
//! A transport hands a command its text arguments or its native payload;
//! [`text::parse`] and [`native::parse`] read them as the Elixir server does,
//! with its `ERR ...` texts, into a [`KvCommand`]. The node decides one on the
//! shard owning its keys with [`decide::decide`], over a view of those keys at
//! a time `now`, into a reply and the [`Change`]s to log. Nothing here knows
//! about shards, logs or sockets.

mod command;
pub mod decide;
pub mod native;
mod number;
pub mod text;

pub use command::{
    Condition, ExpireFlags, GetExpiry, KvCommand, Set, SetExpiry, SetReply, TtlKind,
};

use super::flow::Term;
use super::queue::ServiceError;

/// Keys are 1 to this many bytes, as in Elixir.
pub const MAX_KEY_BYTES: usize = 65_535;
/// Values are at most this many bytes: Elixir's default `max_value_size`.
pub const MAX_VALUE_BYTES: usize = 1_048_576;

/// A stored value: bytes, or the encoding of a term a native `SET` stored
/// that was not a binary, which native reads answer as that term again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Value {
    /// The bytes, or the term's encoding.
    pub bytes: Vec<u8>,
    /// Whether `bytes` encode a term.
    pub term: bool,
}

impl Value {
    /// Plain bytes.
    #[must_use]
    pub const fn bytes(bytes: Vec<u8>) -> Self {
        Self { bytes, term: false }
    }

    /// A native value: a binary's bytes, or any other term's encoding;
    /// `None` when the term cannot be encoded.
    #[must_use]
    pub fn of_term(term: &Term) -> Option<Self> {
        if let Term::Bin(bytes) = term {
            return Some(Self::bytes(bytes.clone()));
        }
        let mut bytes = Vec::new();
        term.encode(&mut bytes)?;
        Some(Self { bytes, term: true })
    }

    /// The reply a native read sends: the term again, or the bytes.
    #[must_use]
    pub fn native(&self) -> Term {
        if self.term
            && let Some((term, rest)) = Term::decode(&self.bytes)
            && rest.is_empty()
        {
            return term;
        }
        Term::Bin(self.bytes.clone())
    }
}

/// A key's value and the time it expires at, if it does (ms since the epoch).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    /// The value.
    pub value: Value,
    /// When reads stop seeing it.
    pub expires_at: Option<u64>,
}

impl Entry {
    /// Whether it is still readable at `now`: Elixir takes a key whose
    /// expiry time has come as missing.
    #[must_use]
    pub fn live(&self, now: u64) -> bool {
        self.expires_at.is_none_or(|at| at > now)
    }
}

/// A change a decision makes, logged as it is and applied without deciding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    /// Stores `value` under `key`, expiring at `expires_at`.
    Set {
        /// The key.
        key: Vec<u8>,
        /// The value.
        value: Value,
        /// When it expires, if it does.
        expires_at: Option<u64>,
    },
    /// Removes `key`.
    Remove {
        /// The key.
        key: Vec<u8>,
    },
    /// Sets or clears `key`'s expiry time, keeping its value.
    Expiry {
        /// The key.
        key: Vec<u8>,
        /// The new expiry time, or none.
        expires_at: Option<u64>,
    },
}

impl Change {
    /// The key it changes.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        match self {
            Self::Set { key, .. } | Self::Remove { key } | Self::Expiry { key, .. } => key,
        }
    }
}

/// When a write makes a key expire: after a span or at a time, in ms; both
/// checked at parse time to fit a signed 64-bit time from any `now` below
/// 2^48 ms (year 10889), as Elixir checks them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum When {
    /// This many ms after the command's time.
    After(i64),
    /// At this time, in ms since the epoch.
    At(i64),
}

impl When {
    /// The expiry time from `now`, which may lie in the past.
    #[must_use]
    pub fn at(self, now: u64) -> i64 {
        match self {
            Self::After(span) => i64::try_from(now).unwrap_or(i64::MAX).saturating_add(span),
            Self::At(at) => at,
        }
    }
}

/// Refuses an empty or oversized key with Elixir's texts.
///
/// # Errors
/// `ERR empty key` or `ERR key too large`.
pub fn check_key(key: &[u8]) -> Result<(), ServiceError> {
    if key.is_empty() {
        Err(ServiceError::rejected("ERR empty key".to_owned()))
    } else if key.len() > MAX_KEY_BYTES {
        Err(ServiceError::rejected("ERR key too large".to_owned()))
    } else {
        Ok(())
    }
}

/// Refuses a value over [`MAX_VALUE_BYTES`] with Elixir's text.
///
/// # Errors
/// `ERR value too large (N bytes, max M bytes)`.
pub fn check_value(bytes: &[u8]) -> Result<(), ServiceError> {
    if bytes.len() > MAX_VALUE_BYTES {
        Err(ServiceError::rejected(format!(
            "ERR value too large ({} bytes, max {MAX_VALUE_BYTES} bytes)",
            bytes.len()
        )))
    } else {
        Ok(())
    }
}

/// Runs key-value commands; implemented by the node. A service without
/// keys refuses them as Elixir refuses an unknown command.
pub trait KvService: Send + Sync {
    /// Decides `command` and replies once its changes are durable.
    fn kv(&self, command: KvCommand, reply: super::queue::Reply<Term>) {
        drop(command);
        reply(Err(ServiceError::rejected(
            "ERR key-value commands are not supported by this server".to_owned(),
        )));
    }
}

#[cfg(test)]
mod tests;
