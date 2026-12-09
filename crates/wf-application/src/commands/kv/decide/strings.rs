//! String writes and reads (ADR-036): `SET` and its kin, `DEL`, `MSET`,
//! the counters, `APPEND`, `SETRANGE`, `GETRANGE`, `GETDEL` and `CAS`.

use super::super::super::flow::Term;
use super::super::super::queue::ServiceError;
use super::super::{Change, Condition, Set, SetExpiry, SetReply, Value, number};
use super::{Decided, View, fits, int, ok};

/// A stored value as a read answers it: a native read gets a stored term
/// back, a text read its bytes.
pub(super) fn reply(value: &Value, native: bool) -> Term {
    if native {
        value.native()
    } else {
        Term::Bin(value.bytes.clone())
    }
}

/// The change storing `value` under `key` until `at`; removing it when that
/// time already passed and it is there.
fn store(view: &View<'_>, key: &[u8], value: Value, at: Option<i64>) -> Option<Change> {
    match at {
        None => Some(Change::Set {
            key: key.to_vec(),
            value,
            expires_at: None,
        }),
        Some(at) => match view.future(at) {
            Some(at) => Some(Change::Set {
                key: key.to_vec(),
                value,
                expires_at: Some(at),
            }),
            None => view
                .keys
                .entry(key)
                .map(|_| Change::Remove { key: key.to_vec() }),
        },
    }
}

fn signed(at: Option<u64>) -> Option<i64> {
    at.map(|at| i64::try_from(at).unwrap_or(i64::MAX))
}

/// `SET`, `SETNX`, `SETEX`, `PSETEX`, `GETSET` and native `SET`.
pub(super) fn set(view: &View<'_>, set: &Set) -> Decided {
    let current = view.live(&set.key);
    let present = current.is_some();
    let mut allowed = match set.condition {
        Condition::Always => true,
        Condition::Missing => !present,
        Condition::Present => present,
    };
    if let Some((equal, expected)) = &set.compare {
        let same = current.is_some_and(|entry| entry.value.bytes == *expected);
        allowed = allowed && same == *equal;
    }
    let mut changes = Vec::new();
    if allowed {
        let at = match set.expiry {
            SetExpiry::Clear => None,
            SetExpiry::Keep => signed(current.and_then(|entry| entry.expires_at)),
            SetExpiry::Set(when) => Some(when.at(view.now)),
        };
        changes.extend(store(view, &set.key, set.value.clone(), at));
    }
    let old = || {
        current.map_or(Term::Nil, |entry| {
            reply(&entry.value, set.reply == SetReply::Native)
        })
    };
    let answer = match set.reply {
        _ if set.get => old(),
        SetReply::Count => Term::Int(i64::from(allowed)),
        SetReply::Native if set.condition == Condition::Missing => Term::Bool(allowed),
        SetReply::Text | SetReply::Native => {
            if allowed {
                ok()
            } else {
                Term::Nil
            }
        }
    };
    Decided {
        reply: answer,
        changes,
    }
}

/// `DEL` and `UNLINK`: removes the live keys, each counted once.
pub(super) fn delete(view: &View<'_>, keys: &[Vec<u8>]) -> Decided {
    let mut changes: Vec<Change> = Vec::new();
    for key in keys {
        let removed = changes.iter().any(|change| change.key() == key.as_slice());
        if !removed && view.live(key).is_some() {
            changes.push(Change::Remove { key: key.clone() });
        }
    }
    Decided {
        reply: int(changes.len()),
        changes,
    }
}

/// `MSET`, or `MSETNX` when `only_new`; the last value of a repeated key
/// wins. Every key stops expiring.
pub(super) fn mset(view: &View<'_>, pairs: &[(Vec<u8>, Value)], only_new: bool) -> Decided {
    if only_new && pairs.iter().any(|(key, _)| view.live(key).is_some()) {
        return Decided::read(Term::Int(0));
    }
    let mut changes: Vec<Change> = Vec::with_capacity(pairs.len());
    for (position, (key, value)) in pairs.iter().enumerate() {
        let later = pairs
            .get(position.saturating_add(1)..)
            .is_some_and(|rest| rest.iter().any(|(other, _)| other == key));
        if !later {
            changes.push(Change::Set {
                key: key.clone(),
                value: value.clone(),
                expires_at: None,
            });
        }
    }
    Decided {
        reply: if only_new { Term::Int(1) } else { ok() },
        changes,
    }
}

/// A new value for a live key, keeping its expiry; or a new key.
fn replace(view: &View<'_>, key: &[u8], bytes: Vec<u8>) -> Change {
    Change::Set {
        key: key.to_vec(),
        value: Value::bytes(bytes),
        expires_at: view.live(key).and_then(|entry| entry.expires_at),
    }
}

/// `INCR`, `DECR`, `INCRBY` and `DECRBY`.
pub(super) fn incr(view: &View<'_>, key: &[u8], delta: i64) -> Result<Decided, ServiceError> {
    let current = match view.live(key) {
        Some(entry) => {
            number::integer(&entry.value.bytes).ok_or_else(super::super::text::not_integer)?
        }
        None => 0,
    };
    let next = current.checked_add(delta).ok_or_else(|| {
        ServiceError::rejected("ERR increment or decrement would overflow".to_owned())
    })?;
    Ok(Decided {
        reply: Term::Int(next),
        changes: vec![replace(view, key, next.to_string().into_bytes())],
    })
}

/// `INCRBYFLOAT`: answers and stores the shortest plain digits.
pub(super) fn incr_float(view: &View<'_>, key: &[u8], delta: f64) -> Result<Decided, ServiceError> {
    let current = match view.live(key) {
        Some(entry) => number::float(&entry.value.bytes)
            .ok_or_else(|| ServiceError::rejected("ERR value is not a valid float".to_owned()))?,
        None => 0.0,
    };
    let next = current + delta;
    if !next.is_finite() {
        return Err(ServiceError::rejected(
            "ERR increment would produce NaN or Infinity".to_owned(),
        ));
    }
    let text = number::format_float(next).into_bytes();
    Ok(Decided {
        reply: Term::Bin(text.clone()),
        changes: vec![replace(view, key, text)],
    })
}

/// `APPEND`: answers the new length.
pub(super) fn append(view: &View<'_>, key: &[u8], suffix: &[u8]) -> Result<Decided, ServiceError> {
    let mut bytes = view
        .live(key)
        .map(|entry| entry.value.bytes.clone())
        .unwrap_or_default();
    fits(bytes.len().saturating_add(suffix.len()))?;
    bytes.extend_from_slice(suffix);
    Ok(Decided {
        reply: int(bytes.len()),
        changes: vec![replace(view, key, bytes)],
    })
}

/// `SETRANGE`: overwrites from `offset`, padding with zero bytes; an empty
/// value only answers the length, as Redis does.
pub(super) fn setrange(
    view: &View<'_>,
    key: &[u8],
    offset: usize,
    value: &[u8],
) -> Result<Decided, ServiceError> {
    let current = view.live(key);
    let length = current.map_or(0, |entry| entry.value.bytes.len());
    if value.is_empty() {
        return Ok(Decided::read(int(length)));
    }
    let end = offset.saturating_add(value.len());
    fits(end.max(length))?;
    let mut bytes = current
        .map(|entry| entry.value.bytes.clone())
        .unwrap_or_default();
    if bytes.len() < end {
        bytes.resize(end, 0);
    }
    if let Some(target) = bytes.get_mut(offset..end) {
        target.copy_from_slice(value);
    }
    Ok(Decided {
        reply: int(bytes.len()),
        changes: vec![replace(view, key, bytes)],
    })
}

/// `GETRANGE`'s bytes, its indexes read as Redis reads them: negative from
/// the end, then clamped to the value.
pub(super) fn range(bytes: &[u8], start: i64, end: i64) -> &[u8] {
    let length = i64::try_from(bytes.len()).unwrap_or(i64::MAX);
    let from_end = |index: i64| {
        if index < 0 {
            length.saturating_add(index)
        } else {
            index
        }
    };
    let start = from_end(start).max(0);
    let end = from_end(end).max(0).min(length.saturating_sub(1));
    if length == 0 || start > end {
        return &[];
    }
    let (Ok(start), Ok(end)) = (usize::try_from(start), usize::try_from(end)) else {
        return &[];
    };
    bytes.get(start..=end).unwrap_or_default()
}

/// `GETDEL`: answers the value and removes it.
pub(super) fn getdel(view: &View<'_>, key: &[u8]) -> Decided {
    match view.live(key) {
        Some(entry) => Decided {
            reply: Term::Bin(entry.value.bytes.clone()),
            changes: vec![Change::Remove { key: key.to_vec() }],
        },
        None => Decided::read(Term::Nil),
    }
}

/// Native `CAS`: nil for a missing key, false for another value, true once
/// `value` replaced `expected`, expiring `ttl` ms later or when it did.
pub(super) fn cas(
    view: &View<'_>,
    key: &[u8],
    (expected, value): (&Value, &Value),
    ttl: Option<u64>,
) -> Decided {
    let Some(entry) = view.live(key) else {
        return Decided::read(Term::Nil);
    };
    if entry.value != *expected {
        return Decided::read(Term::Bool(false));
    }
    let at = match ttl {
        Some(ttl) => Some(view.now.saturating_add(ttl)),
        None => entry.expires_at,
    };
    Decided {
        reply: Term::Bool(true),
        changes: store(view, key, value.clone(), signed(at))
            .into_iter()
            .collect(),
    }
}
