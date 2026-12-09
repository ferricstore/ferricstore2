//! Expiry commands (ADR-036): `EXPIRE` and its kin with Redis 7's flags,
//! `TTL` and its kin, `PERSIST` and `GETEX`.

use super::super::super::flow::Term;
use super::super::super::queue::ServiceError;
use super::super::{Change, ExpireFlags, GetExpiry, TtlKind, When};
use super::{Decided, View};

/// The change ending `key` at `at`: removed when that time has passed.
fn expire_at(view: &View<'_>, key: &[u8], at: i64) -> Change {
    match view.future(at) {
        Some(at) => Change::Expiry {
            key: key.to_vec(),
            expires_at: Some(at),
        },
        None => Change::Remove { key: key.to_vec() },
    }
}

/// Whether `flags` let an expiry of `new` replace `old` (none is never).
fn allowed(flags: ExpireFlags, old: Option<u64>, new: i64) -> bool {
    let old = old.map(|old| i64::try_from(old).unwrap_or(i64::MAX));
    let expiring = flags.expiring.is_none_or(|wanted| wanted == old.is_some());
    let compared = match flags.compare {
        None => true,
        Some(std::cmp::Ordering::Greater) => old.is_some_and(|old| new > old),
        Some(_) => old.is_none_or(|old| new < old),
    };
    expiring && compared
}

/// `EXPIRE`, `PEXPIRE`, `EXPIREAT` and `PEXPIREAT`: 1 when set (or the
/// key removed for a time already past), 0 for a missing key or a flag
/// that refuses.
pub(super) fn expire(view: &View<'_>, key: &[u8], when: When, flags: ExpireFlags) -> Decided {
    let Some(entry) = view.live(key) else {
        return Decided::read(Term::Int(0));
    };
    let at = when.at(view.now);
    if !allowed(flags, entry.expires_at, at) {
        return Decided::read(Term::Int(0));
    }
    Decided {
        reply: Term::Int(1),
        changes: vec![expire_at(view, key, at)],
    }
}

/// `TTL`, `PTTL`, `EXPIRETIME` and `PEXPIRETIME`: -2 for a missing key,
/// -1 for one that does not expire; seconds are rounded to the nearest.
pub(super) fn ttl(view: &View<'_>, key: &[u8], kind: TtlKind) -> Term {
    let Some(entry) = view.live(key) else {
        return Term::Int(-2);
    };
    let Some(at) = entry.expires_at else {
        return Term::Int(-1);
    };
    let left = at.saturating_sub(view.now);
    let value = match kind {
        TtlKind::Seconds => left.saturating_add(500) / 1_000,
        TtlKind::Millis => left,
        TtlKind::AtSeconds => at.saturating_add(500) / 1_000,
        TtlKind::AtMillis => at,
    };
    Term::Int(i64::try_from(value).unwrap_or(i64::MAX))
}

/// `PERSIST`: 1 when the key stopped expiring, 0 otherwise.
pub(super) fn persist(view: &View<'_>, key: &[u8]) -> Decided {
    match view.live(key) {
        Some(entry) if entry.expires_at.is_some() => Decided {
            reply: Term::Int(1),
            changes: vec![Change::Expiry {
                key: key.to_vec(),
                expires_at: None,
            }],
        },
        _ => Decided::read(Term::Int(0)),
    }
}

/// `GETEX`: the value, its expiry changed as asked; nil for a missing key
/// before any refusal of the expiry value.
pub(super) fn getex(
    view: &View<'_>,
    key: &[u8],
    expiry: GetExpiry,
) -> Result<Decided, ServiceError> {
    let Some(entry) = view.live(key) else {
        return Ok(Decided::read(Term::Nil));
    };
    let reply = Term::Bin(entry.value.bytes.clone());
    let changes = match expiry {
        GetExpiry::Refused(text) => return Err(ServiceError::rejected(text.to_owned())),
        GetExpiry::Leave => Vec::new(),
        GetExpiry::Persist if entry.expires_at.is_none() => Vec::new(),
        GetExpiry::Persist => vec![Change::Expiry {
            key: key.to_vec(),
            expires_at: None,
        }],
        GetExpiry::Set(when) => vec![expire_at(view, key, when.at(view.now))],
    };
    Ok(Decided { reply, changes })
}
