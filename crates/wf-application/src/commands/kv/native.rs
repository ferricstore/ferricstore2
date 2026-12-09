//! Key-value commands sent as native opcodes (`GET` 0x0101 to `CAS`
//! 0x0106), their payload maps read as Elixir's native handlers read them
//! (ADR-036). A malformed field is a `bad_request`; what the command then
//! refuses is an error, as in Elixir.

use super::super::flow::Term;
use super::super::queue::ServiceError;
use super::{
    Condition, KvCommand, MAX_KEY_BYTES, Set, SetExpiry, SetReply, Value, When, check_key,
    check_value,
};

/// The largest span added to a time (see the text options).
const MAX_RELATIVE_MS: u64 = 9_223_372_036_854_775_807 - 281_474_976_710_655;

fn bad(text: String) -> ServiceError {
    ServiceError::BadRequest(text)
}

fn binary(payload: &Term, field: &str) -> Result<Vec<u8>, ServiceError> {
    match payload.get(field.as_bytes()) {
        Some(Term::Bin(bytes)) => Ok(bytes.clone()),
        _ => Err(bad(format!("ERR native field {field} must be binary"))),
    }
}

fn any<'a>(payload: &'a Term, field: &str) -> Result<&'a Term, ServiceError> {
    payload
        .get(field.as_bytes())
        .ok_or_else(|| bad(format!("ERR native field {field} is required")))
}

fn binaries(payload: &Term, field: &str) -> Result<Vec<Vec<u8>>, ServiceError> {
    let refused = || bad(format!("ERR native field {field} must be a binary list"));
    let Some(Term::List(items)) = payload.get(field.as_bytes()) else {
        return Err(refused());
    };
    items
        .iter()
        .map(|item| match item {
            Term::Bin(bytes) => Ok(bytes.clone()),
            _ => Err(refused()),
        })
        .collect()
}

fn flag(payload: &Term, field: &str) -> Result<bool, ServiceError> {
    match payload.get(field.as_bytes()) {
        None | Some(Term::Nil) => Ok(false),
        Some(Term::Bool(value)) => Ok(*value),
        Some(_) => Err(bad(format!("ERR native field {field} must be boolean"))),
    }
}

/// An optional integer at least `least`, named in the refusal by `kind`.
fn integer(
    payload: &Term,
    field: &str,
    least: i64,
    kind: &str,
) -> Result<Option<i64>, ServiceError> {
    match payload.get(field.as_bytes()) {
        None | Some(Term::Nil) => Ok(None),
        Some(Term::Int(value)) if *value >= least => Ok(Some(*value)),
        Some(_) => Err(bad(format!("ERR native field {field} must be {kind}"))),
    }
}

fn value(term: &Term) -> Result<Value, ServiceError> {
    let value =
        Value::of_term(term).ok_or_else(|| bad("ERR native value cannot be stored".to_owned()))?;
    check_value(&value.bytes)?;
    Ok(value)
}

/// Reads native command `name` (`GET`, `SET`, `DEL`, `MGET`, `MSET` or
/// `CAS`) from its payload map.
///
/// # Errors
/// A `bad_request` for a malformed field, or the command's refusal.
pub fn parse(name: &str, payload: &Term) -> Result<KvCommand, ServiceError> {
    match name {
        "GET" => {
            let key = binary(payload, "key")?;
            check_key(&key)?;
            Ok(KvCommand::Get { key, native: true })
        }
        "SET" => set(payload),
        "DEL" => Ok(KvCommand::Del {
            keys: binaries(payload, "keys")?,
        }),
        "MGET" => Ok(KvCommand::MGet {
            keys: binaries(payload, "keys")?,
            native: true,
        }),
        "MSET" => mset(payload),
        "CAS" => cas(payload),
        _ => Err(ServiceError::rejected(format!(
            "ERR command {name} is not supported by this server"
        ))),
    }
}

/// Native `SET`: `ttl` ms (0 for none), `exat` s or `pxat` ms, `nx`, `xx`,
/// `get` and `keepttl`.
fn set(payload: &Term) -> Result<KvCommand, ServiceError> {
    let key = binary(payload, "key")?;
    let stored = any(payload, "value")?;
    let ttl = integer(payload, "ttl", 0, "a non-negative integer")?;
    let exat = integer(payload, "exat", 1, "a positive integer")?;
    let pxat = integer(payload, "pxat", 1, "a positive integer")?;
    let (nx, xx) = (flag(payload, "nx")?, flag(payload, "xx")?);
    let (get, keepttl) = (flag(payload, "get")?, flag(payload, "keepttl")?);
    if nx && xx {
        return Err(bad(
            "ERR XX and NX options at the same time are not compatible".to_owned(),
        ));
    }
    let options = [ttl.is_some(), exat.is_some(), pxat.is_some(), keepttl];
    if options.iter().filter(|given| **given).count() > 1 {
        return Err(bad("ERR syntax error".to_owned()));
    }
    let out_of_range =
        || ServiceError::rejected("ERR value is not an integer or out of range".to_owned());
    let expiry = match (ttl, exat, pxat) {
        _ if keepttl => SetExpiry::Keep,
        (Some(ttl), _, _) if ttl > 0 => {
            let span = u64::try_from(ttl).map_err(|_| out_of_range())?;
            if span > MAX_RELATIVE_MS {
                return Err(out_of_range());
            }
            SetExpiry::Set(When::After(ttl))
        }
        (_, Some(seconds), _) => SetExpiry::Set(When::At(
            seconds.checked_mul(1_000).ok_or_else(out_of_range)?,
        )),
        (_, _, Some(ms)) => SetExpiry::Set(When::At(ms)),
        _ => SetExpiry::Clear,
    };
    check_key(&key)?;
    let value = value(stored)?;
    Ok(KvCommand::Set(Box::new(Set {
        key,
        value,
        expiry,
        condition: match (nx, xx) {
            (true, _) => Condition::Missing,
            (_, true) => Condition::Present,
            _ => Condition::Always,
        },
        compare: None,
        get,
        reply: SetReply::Native,
    })))
}

/// Native `MSET`: `pairs` of `{key, value}` maps or `[key, value]` lists.
fn mset(payload: &Term) -> Result<KvCommand, ServiceError> {
    let Some(Term::List(items)) = payload.get(b"pairs") else {
        return Err(bad("ERR native field pairs must be a list".to_owned()));
    };
    let mut shapes = Vec::with_capacity(items.len());
    for item in items {
        let pair = match item {
            Term::Map(_) => match (item.get(b"key"), item.get(b"value")) {
                (Some(Term::Bin(key)), Some(stored)) => Some((key, stored)),
                _ => None,
            },
            Term::List(pair) => match pair.as_slice() {
                [Term::Bin(key), stored] => Some((key, stored)),
                _ => None,
            },
            _ => None,
        };
        shapes.push(pair.ok_or_else(|| {
            bad("ERR native mset pairs must be maps or [key, value] arrays".to_owned())
        })?);
    }
    let mut pairs = Vec::with_capacity(shapes.len());
    for (key, stored) in shapes {
        if key.is_empty() || key.len() > MAX_KEY_BYTES {
            return Err(ServiceError::rejected(
                "ERR key too large or empty".to_owned(),
            ));
        }
        pairs.push((key.clone(), value(stored)?));
    }
    Ok(KvCommand::MSet {
        pairs,
        only_new: false,
    })
}

/// Native `CAS`: `key`, `expected`, `value` and an optional `ttl` in ms.
fn cas(payload: &Term) -> Result<KvCommand, ServiceError> {
    let key = binary(payload, "key")?;
    let expected = Value::of_term(any(payload, "expected")?)
        .ok_or_else(|| bad("ERR native value cannot be stored".to_owned()))?;
    let stored = any(payload, "value")?;
    let ttl = match payload.get(b"ttl") {
        None | Some(Term::Nil) => None,
        Some(Term::Int(ttl)) => Some(
            u64::try_from(*ttl)
                .ok()
                .filter(|ttl| (1..=MAX_RELATIVE_MS).contains(ttl))
                .ok_or_else(|| {
                    ServiceError::rejected("ERR value is not an integer or out of range".to_owned())
                })?,
        ),
        Some(_) => return Err(bad("ERR native field ttl must be an integer".to_owned())),
    };
    check_key(&key)?;
    Ok(KvCommand::Cas {
        key,
        expected,
        value: value(stored)?,
        ttl,
    })
}
