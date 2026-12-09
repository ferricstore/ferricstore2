//! Deciding a key-value command over the keys it reads (ADR-036): a reply
//! and the changes to log, or a refusal that changes nothing. A key whose
//! expiry time has come reads as missing, as in Elixir.

mod expiry;
mod strings;

use super::super::flow::Term;
use super::super::queue::ServiceError;
use super::{Change, Entry, KvCommand, MAX_VALUE_BYTES};

/// The keys a decision reads.
pub trait Keys {
    /// The entry under `key`, expired or not.
    fn entry(&self, key: &[u8]) -> Option<&Entry>;
}

/// A decision: its reply, and the changes to log before sending it.
#[derive(Clone, Debug, PartialEq)]
pub struct Decided {
    /// What the client is answered.
    pub reply: Term,
    /// The changes, in order; none for a read.
    pub changes: Vec<Change>,
}

impl Decided {
    fn read(reply: Term) -> Self {
        Self {
            reply,
            changes: Vec::new(),
        }
    }
}

/// What reading a command's keys at `now` sees.
struct View<'a> {
    keys: &'a dyn Keys,
    now: u64,
}

impl<'a> View<'a> {
    /// The entry under `key` when it has not expired.
    fn live(&self, key: &[u8]) -> Option<&'a Entry> {
        self.keys.entry(key).filter(|entry| entry.live(self.now))
    }

    /// The time an expiry resolves to, or `None` when it already passed.
    fn future(&self, at: i64) -> Option<u64> {
        u64::try_from(at).ok().filter(|at| *at > self.now)
    }
}

fn ok() -> Term {
    Term::text("OK")
}

fn int(value: usize) -> Term {
    Term::Int(i64::try_from(value).unwrap_or(i64::MAX))
}

/// Refuses a value longer than [`MAX_VALUE_BYTES`] a change would make.
fn fits(length: usize) -> Result<(), ServiceError> {
    if length > MAX_VALUE_BYTES {
        Err(ServiceError::rejected(format!(
            "ERR value too large ({length} bytes, max {MAX_VALUE_BYTES} bytes)"
        )))
    } else {
        Ok(())
    }
}

/// Decides `command` at `now` over `keys`.
///
/// # Errors
/// The command's refusal, such as a value that is not an integer.
pub fn decide(command: &KvCommand, now: u64, keys: &dyn Keys) -> Result<Decided, ServiceError> {
    let view = View { keys, now };
    match command {
        KvCommand::Get { key, native } => {
            Ok(Decided::read(view.live(key).map_or(Term::Nil, |entry| {
                strings::reply(&entry.value, *native)
            })))
        }
        KvCommand::MGet { keys, native } => Ok(Decided::read(Term::List(
            keys.iter()
                .map(|key| {
                    view.live(key)
                        .map_or(Term::Nil, |entry| strings::reply(&entry.value, *native))
                })
                .collect(),
        ))),
        KvCommand::Exists { keys } => Ok(Decided::read(int(keys
            .iter()
            .filter(|key| view.live(key).is_some())
            .count()))),
        KvCommand::Strlen { key } => Ok(Decided::read(int(view
            .live(key)
            .map_or(0, |entry| entry.value.bytes.len())))),
        KvCommand::Type { key } => Ok(Decided::read(Term::text(if view.live(key).is_some() {
            "string"
        } else {
            "none"
        }))),
        KvCommand::GetRange { key, start, end } => Ok(Decided::read(Term::Bin(
            view.live(key)
                .map(|entry| strings::range(&entry.value.bytes, *start, *end).to_vec())
                .unwrap_or_default(),
        ))),
        KvCommand::Set(set) => Ok(strings::set(&view, set)),
        KvCommand::Del { keys } => Ok(strings::delete(&view, keys)),
        KvCommand::MSet { pairs, only_new } => Ok(strings::mset(&view, pairs, *only_new)),
        KvCommand::IncrBy { key, delta } => strings::incr(&view, key, *delta),
        KvCommand::IncrByFloat { key, delta } => strings::incr_float(&view, key, *delta),
        KvCommand::Append { key, value } => strings::append(&view, key, value),
        KvCommand::SetRange { key, offset, value } => strings::setrange(&view, key, *offset, value),
        KvCommand::GetDel { key } => Ok(strings::getdel(&view, key)),
        KvCommand::Cas {
            key,
            expected,
            value,
            ttl,
        } => Ok(strings::cas(&view, key, (expected, value), *ttl)),
        KvCommand::GetEx { key, expiry } => expiry::getex(&view, key, *expiry),
        KvCommand::Expire { key, when, flags } => Ok(expiry::expire(&view, key, *when, *flags)),
        KvCommand::Ttl { key, kind } => Ok(Decided::read(expiry::ttl(&view, key, *kind))),
        KvCommand::Persist { key } => Ok(expiry::persist(&view, key)),
    }
}
