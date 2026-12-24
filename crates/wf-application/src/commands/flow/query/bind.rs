//! Checking a parsed query and binding its parameters, as `Request.validate`
//! and `Binder.bind/2` do: every named parameter must be supplied and used,
//! values must have their field's type and size, collections and counts need
//! exactly one `partition_key =` predicate, and order fields are distinct
//! integer fields.

mod validate;

pub(super) use validate::compare;

use super::super::term::Term;
use super::ParamRef;
use super::error::{Cause, Failure, Reason};
use super::field::{Field, ValueType};
use super::fql::{Literal, Parsed, Predicate, Value};

/// Most named parameters.
const MAX_PARAMETERS: usize = 64;

/// Binds `params` into `parsed`, checking it before and after.
///
/// # Errors
/// The first failing check's query failure.
pub fn bind(parsed: Parsed, params: &[(Vec<u8>, Term)]) -> Result<Parsed, Failure> {
    bind_with(
        parsed,
        params.len(),
        |name| {
            params
                .iter()
                .find(|(k, _)| k.as_slice() == name.as_bytes())
                .map(|(_, v)| v)
        },
        term_to_literal,
    )
}

/// Zero-`Term` variant of [`bind`] accepting borrowed [`ParamRef`] slices.
///
/// # Errors
/// The first failing check's query failure.
pub fn bind_borrowed(parsed: Parsed, params: &[(&[u8], ParamRef<'_>)]) -> Result<Parsed, Failure> {
    bind_with(
        parsed,
        params.len(),
        |name| {
            params
                .iter()
                .find(|(k, _)| *k == name.as_bytes())
                .map(|(_, v)| *v)
        },
        |supplied| Some(param_ref_to_literal(supplied)),
    )
}

fn bind_with<P>(
    mut parsed: Parsed,
    param_count: usize,
    lookup: impl Fn(&str) -> Option<P>,
    to_literal: impl Fn(P) -> Option<(Literal, Option<ValueType>)>,
) -> Result<Parsed, Failure> {
    validate::validate(&parsed, false)?;
    let names = names(&parsed)?;
    if param_count > names.len() {
        return Err(Failure::with_cause(
            Reason::UnexpectedParameter,
            Cause::UnexpectedParameter {
                expected: names.len(),
                supplied: param_count,
            },
        ));
    }
    let missing: Vec<String> = names
        .iter()
        .filter(|name| lookup(name).is_none())
        .cloned()
        .collect();
    if !missing.is_empty() {
        return Err(Failure::with_cause(
            Reason::MissingParameter,
            Cause::MissingParameters(missing),
        ));
    }
    for predicate in &mut parsed.predicates {
        let field = predicate.field().clone();
        for value in values_mut(predicate) {
            *value = bound(Some(&field), value, &lookup, &to_literal)?;
        }
    }
    if let Some(cursor) = &mut parsed.cursor {
        *cursor = bound(None, cursor, &lookup, &to_literal)?;
    }
    validate::validate(&parsed, true)?;
    Ok(parsed)
}

fn values(predicate: &Predicate) -> Vec<&Value> {
    match predicate {
        Predicate::Eq(_, value) => vec![value],
        Predicate::In(_, values) => values.iter().collect(),
        Predicate::Range(_, lower, upper) | Predicate::TimeWindow(_, lower, upper) => {
            vec![lower, upper]
        }
        Predicate::IsNull(_) | Predicate::IsMissing(_) => Vec::new(),
    }
}

fn values_mut(predicate: &mut Predicate) -> Vec<&mut Value> {
    match predicate {
        Predicate::Eq(_, value) => vec![value],
        Predicate::In(_, values) => values.iter_mut().collect(),
        Predicate::Range(_, lower, upper) | Predicate::TimeWindow(_, lower, upper) => {
            vec![lower, upper]
        }
        Predicate::IsNull(_) | Predicate::IsMissing(_) => Vec::new(),
    }
}

/// Each parameter and the type its field declares, in order of first use:
/// how text values decode (audit gap G39).
pub(super) fn declared(parsed: &Parsed) -> Vec<(String, ValueType)> {
    let mut found: Vec<(String, ValueType)> = Vec::new();
    let used = parsed
        .predicates
        .iter()
        .flat_map(values)
        .chain(parsed.cursor.as_ref());
    for value in used {
        if let Value::Parameter(kind, name) = value
            && !found.iter().any(|(seen, _)| seen == name)
        {
            found.push((name.clone(), *kind));
        }
    }
    found
}

/// The parameter names in order of first use.
fn names(parsed: &Parsed) -> Result<Vec<String>, Failure> {
    let mut names: Vec<String> = Vec::new();
    let used = parsed
        .predicates
        .iter()
        .flat_map(values)
        .chain(parsed.cursor.as_ref());
    for value in used {
        if let Value::Parameter(_, name) = value
            && !names.contains(name)
        {
            names.push(name.clone());
        }
    }
    if names.len() > MAX_PARAMETERS {
        return Err(Failure::with_cause(
            Reason::UnsupportedQueryShape,
            Cause::TooManyParameters,
        ));
    }
    Ok(names)
}

/// The literal a term holds, or `None` for a null, list or map.
fn term_to_literal(supplied: &Term) -> Option<(Literal, Option<ValueType>)> {
    match supplied {
        Term::Bin(bytes) => Some((Literal::Keyword(bytes.clone()), Some(ValueType::Keyword))),
        Term::Int(number) => Some((Literal::Integer(*number), Some(ValueType::Integer))),
        Term::Float(number) => Some((Literal::Float(*number), None)),
        Term::Bool(flag) => Some((Literal::Boolean(*flag), None)),
        _ => None,
    }
}

fn param_ref_to_literal(supplied: ParamRef<'_>) -> (Literal, Option<ValueType>) {
    match supplied {
        ParamRef::Bin(bytes) => (Literal::Keyword(bytes.to_vec()), Some(ValueType::Keyword)),
        ParamRef::Int(number) => (Literal::Integer(number), Some(ValueType::Integer)),
        ParamRef::Float(number) => (Literal::Float(number), None),
        ParamRef::Bool(flag) => (Literal::Boolean(flag), None),
    }
}

/// A parameter's value as a literal of its declared type.
fn bound<P>(
    field: Option<&Field>,
    value: &Value,
    lookup: &impl Fn(&str) -> Option<P>,
    to_literal: &impl Fn(P) -> Option<(Literal, Option<ValueType>)>,
) -> Result<Value, Failure> {
    let Value::Parameter(declared, name) = value else {
        return Ok(value.clone());
    };
    let supplied = lookup(name).ok_or_else(|| {
        Failure::with_cause(
            Reason::MissingParameter,
            Cause::MissingParameters(vec![name.clone()]),
        )
    })?;
    match to_literal(supplied) {
        Some((literal, actual)) if *declared == ValueType::Dynamic || actual == Some(*declared) => {
            Ok(Value::Literal(literal))
        }
        _ => {
            let cause = field.map_or(Cause::CursorInvalidType, |field| {
                Cause::ParameterTypeMismatch(field.clone())
            });
            Err(Failure::with_cause(Reason::InvalidParameterType, cause))
        }
    }
}
