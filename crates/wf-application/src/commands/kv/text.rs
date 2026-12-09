//! Key-value commands sent as text (`COMMAND_EXEC`), read as Elixir's
//! `Strings`, `Expiry` and `Generic` handlers read them (ADR-036).

mod options;

use super::super::flow::Term;
use super::super::queue::ServiceError;
use super::{
    Condition, KvCommand, Set, SetExpiry, SetReply, TtlKind, Value, check_key, check_value, number,
};

/// The commands this module reads, upper case.
pub const COMMANDS: [&str; 33] = [
    "GET",
    "SET",
    "SETNX",
    "SETEX",
    "PSETEX",
    "GETSET",
    "GETDEL",
    "GETEX",
    "MGET",
    "MSET",
    "MSETNX",
    "DEL",
    "UNLINK",
    "EXISTS",
    "INCR",
    "DECR",
    "INCRBY",
    "DECRBY",
    "INCRBYFLOAT",
    "APPEND",
    "STRLEN",
    "GETRANGE",
    "SETRANGE",
    "EXPIRE",
    "PEXPIRE",
    "EXPIREAT",
    "PEXPIREAT",
    "TTL",
    "PTTL",
    "EXPIRETIME",
    "PEXPIRETIME",
    "PERSIST",
    "TYPE",
];

/// The largest `SETRANGE` offset Redis takes (512 MiB less a byte).
const MAX_SETRANGE_OFFSET: i64 = 536_870_911;

fn rejected(text: &str) -> ServiceError {
    ServiceError::rejected(text.to_owned())
}

/// Elixir's arity refusal, naming the command in lower case.
pub(super) fn arity(name: &str) -> ServiceError {
    ServiceError::rejected(format!(
        "ERR wrong number of arguments for '{}' command",
        name.to_ascii_lowercase()
    ))
}

pub(super) fn not_integer() -> ServiceError {
    rejected("ERR value is not an integer or out of range")
}

/// Whether `upper` names a command this module reads.
#[must_use]
pub fn is_kv(upper: &str) -> bool {
    COMMANDS.contains(&upper)
}

/// A `COMMAND_EXEC` argument as bytes, as Elixir's `native_arg` turns
/// integers, floats and atoms into text.
fn argument(term: &Term) -> Result<Vec<u8>, ServiceError> {
    match term {
        Term::Bin(bytes) => Ok(bytes.clone()),
        Term::Int(value) => Ok(value.to_string().into_bytes()),
        Term::Float(value) => Ok(format!("{value:?}").into_bytes()),
        Term::Bool(value) => Ok(value.to_string().into_bytes()),
        Term::Nil => Ok(b"nil".to_vec()),
        Term::List(_) | Term::Map(_) => Err(rejected(
            "ERR native field args contains an unsupported value",
        )),
    }
}

/// Reads command `upper` (upper case) with `args`.
///
/// # Errors
/// Elixir's refusal for bad arguments, or an unknown command.
pub fn parse(upper: &str, args: &[Term]) -> Result<KvCommand, ServiceError> {
    let args = args.iter().map(argument).collect::<Result<Vec<_>, _>>()?;
    match (upper, args.as_slice()) {
        ("GET", [key]) => {
            check_key(key)?;
            Ok(KvCommand::Get {
                key: key.clone(),
                native: false,
            })
        }
        ("SET", [key, value, opts @ ..]) => options::set(key, value, opts),
        ("SETNX", [key, value]) => plain_set(key, value, Condition::Missing, SetReply::Count),
        ("GETSET", [key, value]) => {
            let mut command = plain_set(key, value, Condition::Always, SetReply::Text)?;
            if let KvCommand::Set(set) = &mut command {
                set.get = true;
            }
            Ok(command)
        }
        ("SETEX" | "PSETEX", [key, span, value]) => timed_set(upper, key, span, value),
        ("GETDEL", [key]) => Ok(KvCommand::GetDel { key: key.clone() }),
        ("GETEX", [key, opts @ ..]) => Ok(KvCommand::GetEx {
            key: key.clone(),
            expiry: options::get_expiry(opts)?,
        }),
        ("MGET", keys @ [_, ..]) => Ok(KvCommand::MGet {
            keys: keys.to_vec(),
            native: false,
        }),
        ("MSET" | "MSETNX", pairs) => mset(upper, pairs),
        ("DEL" | "UNLINK", keys @ [_, ..]) => Ok(KvCommand::Del {
            keys: keys.to_vec(),
        }),
        ("EXISTS", keys @ [_, ..]) => Ok(KvCommand::Exists {
            keys: keys.to_vec(),
        }),
        ("INCR" | "DECR" | "INCRBY" | "DECRBY" | "INCRBYFLOAT", _) => incr(upper, &args),
        ("APPEND", [key, value]) => {
            check_value(value)?;
            Ok(KvCommand::Append {
                key: key.clone(),
                value: value.clone(),
            })
        }
        ("STRLEN", [key]) => Ok(KvCommand::Strlen { key: key.clone() }),
        ("GETRANGE", [key, start, end]) => Ok(KvCommand::GetRange {
            key: key.clone(),
            start: number::integer(start).ok_or_else(not_integer)?,
            end: number::integer(end).ok_or_else(not_integer)?,
        }),
        ("SETRANGE", [key, offset, value]) => setrange(key, offset, value),
        ("EXPIRE" | "PEXPIRE" | "EXPIREAT" | "PEXPIREAT", [key, time, flags @ ..]) => {
            options::expire(upper, key, time, flags)
        }
        ("TTL" | "PTTL" | "EXPIRETIME" | "PEXPIRETIME", [key]) => Ok(KvCommand::Ttl {
            key: key.clone(),
            kind: match upper {
                "TTL" => TtlKind::Seconds,
                "PTTL" => TtlKind::Millis,
                "EXPIRETIME" => TtlKind::AtSeconds,
                _ => TtlKind::AtMillis,
            },
        }),
        ("PERSIST", [key]) => Ok(KvCommand::Persist { key: key.clone() }),
        ("TYPE", [key]) => Ok(KvCommand::Type { key: key.clone() }),
        (name, _) if is_kv(name) => Err(arity(name)),
        (name, _) => Err(ServiceError::rejected(format!(
            "ERR command {name} is not supported by this server"
        ))),
    }
}

/// A `SET` with no options beyond `condition`.
fn plain_set(
    key: &[u8],
    value: &[u8],
    condition: Condition,
    reply: SetReply,
) -> Result<KvCommand, ServiceError> {
    check_key(key)?;
    check_value(value)?;
    Ok(KvCommand::Set(Box::new(Set {
        key: key.to_vec(),
        value: Value::bytes(value.to_vec()),
        expiry: SetExpiry::Clear,
        condition,
        compare: None,
        get: false,
        reply,
    })))
}

/// `SETEX` and `PSETEX`: a positive span in seconds or ms.
fn timed_set(
    upper: &str,
    key: &[u8],
    span: &[u8],
    value: &[u8],
) -> Result<KvCommand, ServiceError> {
    let span = number::integer(span).ok_or_else(not_integer)?;
    if span <= 0 {
        return Err(ServiceError::rejected(format!(
            "ERR invalid expire time in '{}' command",
            upper.to_ascii_lowercase()
        )));
    }
    let multiplier = if upper == "SETEX" { 1_000 } else { 1 };
    let when = options::relative(span, multiplier).ok_or_else(not_integer)?;
    let mut command = plain_set(key, value, Condition::Always, SetReply::Text)?;
    if let KvCommand::Set(set) = &mut command {
        set.expiry = SetExpiry::Set(when);
    }
    Ok(command)
}

/// `MSET` and `MSETNX`: key and value pairs.
fn mset(upper: &str, pairs: &[Vec<u8>]) -> Result<KvCommand, ServiceError> {
    if pairs.is_empty() || !pairs.len().is_multiple_of(2) {
        return Err(arity(upper));
    }
    let mut out = Vec::with_capacity(pairs.len() / 2);
    for [key, value] in pairs.as_chunks::<2>().0 {
        if key.is_empty() || key.len() > super::MAX_KEY_BYTES {
            return Err(rejected("ERR key too large or empty"));
        }
        check_value(value)?;
        out.push((key.clone(), Value::bytes(value.clone())));
    }
    Ok(KvCommand::MSet {
        pairs: out,
        only_new: upper == "MSETNX",
    })
}

/// `INCR`, `DECR`, `INCRBY`, `DECRBY` and `INCRBYFLOAT`.
fn incr(upper: &str, args: &[Vec<u8>]) -> Result<KvCommand, ServiceError> {
    let key = |key: &Vec<u8>| key.clone();
    match (upper, args) {
        ("INCR", [name]) => Ok(KvCommand::IncrBy {
            key: key(name),
            delta: 1,
        }),
        ("DECR", [name]) => Ok(KvCommand::IncrBy {
            key: key(name),
            delta: -1,
        }),
        ("INCRBY", [name, delta]) => Ok(KvCommand::IncrBy {
            key: key(name),
            delta: number::integer(delta).ok_or_else(not_integer)?,
        }),
        ("DECRBY", [name, delta]) => {
            let delta = number::integer(delta).ok_or_else(not_integer)?;
            let delta = delta
                .checked_neg()
                .ok_or_else(|| rejected("ERR decrement would overflow"))?;
            Ok(KvCommand::IncrBy {
                key: key(name),
                delta,
            })
        }
        ("INCRBYFLOAT", [name, delta]) => Ok(KvCommand::IncrByFloat {
            key: key(name),
            delta: number::float(delta)
                .ok_or_else(|| rejected("ERR value is not a valid float"))?,
        }),
        _ => Err(arity(upper)),
    }
}

/// `SETRANGE`: an offset from 0 to Redis's largest.
fn setrange(key: &[u8], offset: &[u8], value: &[u8]) -> Result<KvCommand, ServiceError> {
    let offset = number::integer(offset).ok_or_else(not_integer)?;
    if offset < 0 {
        return Err(rejected("ERR offset is out of range"));
    }
    if offset > MAX_SETRANGE_OFFSET {
        return Err(rejected(
            "ERR string exceeds maximum allowed size (proto-max-bulk-len)",
        ));
    }
    let offset = usize::try_from(offset).map_err(|_| not_integer())?;
    Ok(KvCommand::SetRange {
        key: key.to_vec(),
        offset,
        value: value.to_vec(),
    })
}
