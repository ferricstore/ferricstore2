//! The parsed form of a key-value command and its options (ADR-036).

use super::super::queue::{ServiceError, slot_for_key};
use super::{Value, When};

/// A `SET`'s condition on the key being there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Condition {
    /// Set whether or not it is there.
    Always,
    /// `NX`: only when it is missing.
    Missing,
    /// `XX`: only when it is there.
    Present,
}

/// A `SET`'s expiry: cleared, kept, or set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetExpiry {
    /// No option: the key stops expiring.
    Clear,
    /// `KEEPTTL`: the key keeps its expiry.
    Keep,
    /// `EX`, `PX`, `EXAT` or `PXAT`.
    Set(When),
}

/// How a `SET` answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetReply {
    /// `OK` or nil, or with `GET` the old value: text `SET`, `SETEX`,
    /// `PSETEX` and `GETSET`.
    Text,
    /// 1 or 0: `SETNX`.
    Count,
    /// `OK`; with `nx` true or false; with `get` the old value as a term:
    /// native `SET`.
    Native,
}

/// `SET` and the commands that are one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Set {
    /// The key.
    pub key: Vec<u8>,
    /// The new value.
    pub value: Value,
    /// Its expiry.
    pub expiry: SetExpiry,
    /// `NX` or `XX`.
    pub condition: Condition,
    /// `IFEQ` (true) or `IFNE` (false) and the value compared.
    pub compare: Option<(bool, Vec<u8>)>,
    /// `GET`: answer the old value.
    pub get: bool,
    /// How it answers.
    pub reply: SetReply,
}

/// `EXPIRE`'s `NX`, `XX`, `GT` and `LT`, any that apply.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExpireFlags {
    /// `NX` (false): only when the key has no expiry; `XX` (true): only
    /// when it has one.
    pub expiring: Option<bool>,
    /// `GT` (`Greater`): only when the new time is later, no expiry
    /// counting as never; `LT` (`Less`): only when it is earlier.
    pub compare: Option<std::cmp::Ordering>,
}

/// What `TTL` and its kin answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TtlKind {
    /// `TTL`: seconds left, rounded.
    Seconds,
    /// `PTTL`: ms left.
    Millis,
    /// `EXPIRETIME`: the expiry time in seconds.
    AtSeconds,
    /// `PEXPIRETIME`: the expiry time in ms.
    AtMillis,
}

/// `GETEX`'s expiry change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GetExpiry {
    /// No option: leave it.
    Leave,
    /// `PERSIST`.
    Persist,
    /// `EX`, `PX`, `EXAT` or `PXAT`.
    Set(When),
    /// A bad expiry value: Redis answers nil for a missing key, and this
    /// error only for one that is there.
    Refused(&'static str),
}

/// One parsed key-value command.
#[derive(Clone, Debug, PartialEq)]
pub enum KvCommand {
    /// `GET`; a native one answers a stored term as itself.
    Get {
        /// The key.
        key: Vec<u8>,
        /// Whether a stored term is answered as itself.
        native: bool,
    },
    /// `SET` and its kin.
    Set(Box<Set>),
    /// `DEL` and `UNLINK`.
    Del {
        /// The keys, in request order.
        keys: Vec<Vec<u8>>,
    },
    /// `EXISTS`.
    Exists {
        /// The keys, each counted.
        keys: Vec<Vec<u8>>,
    },
    /// `MGET`.
    MGet {
        /// The keys, in reply order.
        keys: Vec<Vec<u8>>,
        /// Whether stored terms are answered as themselves.
        native: bool,
    },
    /// `MSET`, or with `only_new` `MSETNX`; one slot.
    MSet {
        /// Keys and values, in request order.
        pairs: Vec<(Vec<u8>, Value)>,
        /// `MSETNX`: only when every key is missing.
        only_new: bool,
    },
    /// `INCR`, `DECR`, `INCRBY` and `DECRBY`.
    IncrBy {
        /// The key.
        key: Vec<u8>,
        /// What is added.
        delta: i64,
    },
    /// `INCRBYFLOAT`.
    IncrByFloat {
        /// The key.
        key: Vec<u8>,
        /// What is added.
        delta: f64,
    },
    /// `APPEND`.
    Append {
        /// The key.
        key: Vec<u8>,
        /// The bytes appended.
        value: Vec<u8>,
    },
    /// `STRLEN`.
    Strlen {
        /// The key.
        key: Vec<u8>,
    },
    /// `GETDEL`.
    GetDel {
        /// The key.
        key: Vec<u8>,
    },
    /// `GETEX`.
    GetEx {
        /// The key.
        key: Vec<u8>,
        /// The expiry change.
        expiry: GetExpiry,
    },
    /// `GETRANGE`.
    GetRange {
        /// The key.
        key: Vec<u8>,
        /// The first index, negative from the end.
        start: i64,
        /// The last index, negative from the end.
        end: i64,
    },
    /// `SETRANGE`.
    SetRange {
        /// The key.
        key: Vec<u8>,
        /// Where the bytes go.
        offset: usize,
        /// The bytes written.
        value: Vec<u8>,
    },
    /// `EXPIRE`, `PEXPIRE`, `EXPIREAT` and `PEXPIREAT`.
    Expire {
        /// The key.
        key: Vec<u8>,
        /// The new expiry time.
        when: When,
        /// `NX`, `XX`, `GT` and `LT`.
        flags: ExpireFlags,
    },
    /// `TTL`, `PTTL`, `EXPIRETIME` and `PEXPIRETIME`.
    Ttl {
        /// The key.
        key: Vec<u8>,
        /// What is answered.
        kind: TtlKind,
    },
    /// `PERSIST`.
    Persist {
        /// The key.
        key: Vec<u8>,
    },
    /// `TYPE`.
    Type {
        /// The key.
        key: Vec<u8>,
    },
    /// Native `CAS`: set `value` when the key holds `expected`, expiring
    /// `ttl` ms later when given, else when it did.
    Cas {
        /// The key.
        key: Vec<u8>,
        /// The value it must hold.
        expected: Value,
        /// Its new value.
        value: Value,
        /// Its new expiry span in ms, if any.
        ttl: Option<u64>,
    },
}

impl KvCommand {
    /// Every key it names, in request order.
    #[must_use]
    pub fn keys(&self) -> Vec<&[u8]> {
        match self {
            Self::Del { keys } | Self::Exists { keys } | Self::MGet { keys, .. } => {
                keys.iter().map(Vec::as_slice).collect()
            }
            Self::MSet { pairs, .. } => pairs.iter().map(|(key, _)| key.as_slice()).collect(),
            Self::Set(set) => vec![set.key.as_slice()],
            Self::Get { key, .. }
            | Self::IncrBy { key, .. }
            | Self::IncrByFloat { key, .. }
            | Self::Append { key, .. }
            | Self::Strlen { key }
            | Self::GetDel { key }
            | Self::GetEx { key, .. }
            | Self::GetRange { key, .. }
            | Self::SetRange { key, .. }
            | Self::Expire { key, .. }
            | Self::Ttl { key, .. }
            | Self::Persist { key }
            | Self::Type { key }
            | Self::Cas { key, .. } => vec![key.as_slice()],
        }
    }

    /// Whether it only reads.
    #[must_use]
    pub const fn reads_only(&self) -> bool {
        matches!(
            self,
            Self::Get { .. }
                | Self::Exists { .. }
                | Self::MGet { .. }
                | Self::Strlen { .. }
                | Self::GetRange { .. }
                | Self::Ttl { .. }
                | Self::Type { .. }
        ) || matches!(
            self,
            Self::GetEx {
                expiry: GetExpiry::Leave,
                ..
            }
        )
    }

    /// The same command over `positions` of its keys, for a shard holding
    /// only those; `None` for a command that cannot be split.
    #[must_use]
    pub fn part(&self, positions: &[usize]) -> Option<Self> {
        let pick = |keys: &[Vec<u8>]| -> Option<Vec<Vec<u8>>> {
            positions.iter().map(|at| keys.get(*at).cloned()).collect()
        };
        match self {
            Self::Del { keys } => Some(Self::Del { keys: pick(keys)? }),
            Self::Exists { keys } => Some(Self::Exists { keys: pick(keys)? }),
            Self::MGet { keys, native } => Some(Self::MGet {
                keys: pick(keys)?,
                native: *native,
            }),
            _ => None,
        }
    }

    /// The slot of its keys; `CROSSSLOT` for an `MSET` or `MSETNX` whose
    /// keys lie in several, which Elixir refuses before writing.
    ///
    /// # Errors
    /// [`ServiceError::Rejected`] with Elixir's `CROSSSLOT` text.
    pub fn one_slot(&self) -> Result<Option<u16>, ServiceError> {
        let mut slots = self.keys().into_iter().map(slot_for_key);
        let Some(first) = slots.next() else {
            return Ok(None);
        };
        if matches!(self, Self::MSet { .. }) && slots.any(|slot| slot != first) {
            return Err(ServiceError::rejected(
                "CROSSSLOT Keys in request don't hash to the same slot".to_owned(),
            ));
        }
        Ok(Some(first))
    }
}
