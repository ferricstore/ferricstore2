//! Option lists of text `SET`, `GETEX` and `EXPIRE` (ADR-036), read in
//! order, case-insensitively, with Elixir's texts.

use super::super::super::queue::ServiceError;
use super::super::{
    Condition, ExpireFlags, GetExpiry, KvCommand, Set, SetExpiry, SetReply, Value, When, check_key,
    check_value, number,
};
use super::{not_integer, rejected};

/// The largest span Elixir adds to a time: `i64::MAX` less the largest
/// hybrid clock time, so any `now` plus it still fits.
const MAX_RELATIVE_MS: i64 = i64::MAX - 281_474_976_710_655;

fn syntax() -> ServiceError {
    rejected("ERR syntax error")
}

fn invalid(command: &str) -> ServiceError {
    ServiceError::rejected(format!("ERR invalid expire time in '{command}' command"))
}

/// `value` times `multiplier` ms from now, when it fits.
pub(super) fn relative(value: i64, multiplier: i64) -> Option<When> {
    let span = value.checked_mul(multiplier)?;
    (span <= MAX_RELATIVE_MS).then_some(When::After(span))
}

/// `value` times `multiplier` ms since the epoch, when it fits.
fn absolute(value: i64, multiplier: i64) -> Option<When> {
    value.checked_mul(multiplier).map(When::At)
}

/// An expiry option's name: its multiplier and whether it is absolute.
fn unit(option: &[u8]) -> Option<(i64, bool)> {
    match option {
        b"EX" => Some((1_000, false)),
        b"PX" => Some((1, false)),
        b"EXAT" => Some((1_000, true)),
        b"PXAT" => Some((1, true)),
        _ => None,
    }
}

/// A positive expiry value for `command`: Elixir answers a value that is
/// not an integer, or does not fit, with the integer text.
fn positive(
    raw: &[u8],
    (multiplier, absolute_time): (i64, bool),
    command: &str,
) -> Result<When, ServiceError> {
    let value = number::integer(raw).ok_or_else(not_integer)?;
    if value <= 0 {
        return Err(invalid(command));
    }
    let when = if absolute_time {
        absolute(value, multiplier)
    } else {
        relative(value, multiplier)
    };
    when.ok_or_else(not_integer)
}

/// `SET key value [options]`.
pub(super) fn set(key: &[u8], value: &[u8], opts: &[Vec<u8>]) -> Result<KvCommand, ServiceError> {
    check_key(key)?;
    let mut set = Set {
        key: key.to_vec(),
        value: Value::bytes(value.to_vec()),
        expiry: SetExpiry::Clear,
        condition: Condition::Always,
        compare: None,
        get: false,
        reply: SetReply::Text,
    };
    let (mut nx, mut xx) = (false, false);
    let mut rest = opts;
    while let Some((option, tail)) = rest.split_first() {
        let option = option.to_ascii_uppercase();
        rest = tail;
        match option.as_slice() {
            b"NX" => nx = true,
            b"XX" => xx = true,
            b"GET" => set.get = true,
            b"KEEPTTL" if set.expiry == SetExpiry::Clear => set.expiry = SetExpiry::Keep,
            b"IFEQ" | b"IFNE" if set.compare.is_none() => {
                let (expected, tail) = rest.split_first().ok_or_else(syntax)?;
                set.compare = Some((option == b"IFEQ", expected.clone()));
                rest = tail;
            }
            name => {
                let unit = unit(name).ok_or_else(syntax)?;
                let (raw, tail) = rest.split_first().ok_or_else(syntax)?;
                if set.expiry != SetExpiry::Clear {
                    return Err(syntax());
                }
                set.expiry = SetExpiry::Set(positive(raw, unit, "set")?);
                rest = tail;
            }
        }
    }
    set.condition = match (nx, xx) {
        (true, true) => return Err(syntax()),
        (true, false) => Condition::Missing,
        (false, true) => Condition::Present,
        (false, false) => Condition::Always,
    };
    check_value(value)?;
    Ok(KvCommand::Set(Box::new(set)))
}

/// `GETEX`'s options: none, `PERSIST`, or one expiry. A bad value is kept
/// for the decision, which answers nil for a missing key first.
pub(super) fn get_expiry(opts: &[Vec<u8>]) -> Result<GetExpiry, ServiceError> {
    let upper = |raw: &Vec<u8>| raw.to_ascii_uppercase();
    match opts {
        [] => Ok(GetExpiry::Leave),
        [option] if upper(option) == b"PERSIST" => Ok(GetExpiry::Persist),
        [option, raw] => {
            let unit = unit(&upper(option)).ok_or_else(syntax)?;
            Ok(match positive(raw, unit, "getex") {
                Ok(when) => GetExpiry::Set(when),
                Err(ServiceError::Rejected(text)) if text.contains("invalid expire") => {
                    GetExpiry::Refused("ERR invalid expire time in 'getex' command")
                }
                Err(_) => GetExpiry::Refused("ERR value is not an integer or out of range"),
            })
        }
        _ => Err(syntax()),
    }
}

/// `EXPIRE`, `PEXPIRE`, `EXPIREAT` and `PEXPIREAT`: flags are read first,
/// then the time, which may be zero or negative and then removes the key.
pub(super) fn expire(
    upper: &str,
    key: &[u8],
    time: &[u8],
    flags: &[Vec<u8>],
) -> Result<KvCommand, ServiceError> {
    let flags = expire_flags(flags)?;
    let value = number::integer(time).ok_or_else(not_integer)?;
    let when = match upper {
        "EXPIRE" => relative(value, 1_000),
        "PEXPIRE" => relative(value, 1),
        "EXPIREAT" => absolute(value, 1_000),
        _ => absolute(value, 1),
    };
    let when = when.ok_or_else(|| invalid(&upper.to_ascii_lowercase()))?;
    Ok(KvCommand::Expire {
        key: key.to_vec(),
        when,
        flags,
    })
}

/// `NX`, `XX`, `GT` and `LT` as Redis 7 reads them: `NX` alone, `GT` and
/// `LT` apart, `XX` with either, a repeated flag once.
fn expire_flags(flags: &[Vec<u8>]) -> Result<ExpireFlags, ServiceError> {
    let (mut nx, mut xx, mut gt, mut lt) = (false, false, false, false);
    for flag in flags {
        match flag.to_ascii_uppercase().as_slice() {
            b"NX" => nx = true,
            b"XX" => xx = true,
            b"GT" => gt = true,
            b"LT" => lt = true,
            _ => {
                return Err(ServiceError::rejected(format!(
                    "ERR Unsupported option {}",
                    String::from_utf8_lossy(flag)
                )));
            }
        }
    }
    if nx && (xx || gt || lt) {
        return Err(rejected(
            "ERR NX and XX, GT or LT options at the same time are not compatible",
        ));
    }
    if gt && lt {
        return Err(rejected(
            "ERR GT and LT options at the same time are not compatible",
        ));
    }
    Ok(ExpireFlags {
        expiring: (nx || xx).then_some(xx),
        compare: if gt {
            Some(std::cmp::Ordering::Greater)
        } else {
            lt.then_some(std::cmp::Ordering::Less)
        },
    })
}
