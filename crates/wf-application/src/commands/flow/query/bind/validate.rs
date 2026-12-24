//! `Request.validate/2`: what a parsed request must hold before its
//! parameters are bound and again after, each refusal with its cause.

use std::cmp::Ordering;

use super::super::error::{Cause, Failure, Reason};
use super::super::field::{Field, ValueType};
use super::super::fql::{Direction, Literal, Parsed, Predicate, Shape, Value};

/// Longest parameter name.
const MAX_PARAMETER_NAME_BYTES: usize = 128;
/// Shortest and longest cursor tokens.
const MIN_CURSOR_BYTES: usize = 16;
const MAX_CURSOR_BYTES: usize = 4_096;
/// Longest key, partition included.
const MAX_KEY_BYTES: usize = 65_535;
/// What a partitioned state key adds to a run id: `f:{f:<43>}:s:`.
const STATE_KEY_OVERHEAD: usize = 52;
/// Longest attribute or state metadata text.
const MAX_METADATA_VALUE_BYTES: usize = 256;
/// Longest text for any other field.
const MAX_TEXT_BYTES: usize = 1_024;

const TIME_FIELDS: [Field; 4] = [
    Field::CreatedAtMs,
    Field::UpdatedAtMs,
    Field::NextRunAtMs,
    Field::LeaseDeadlineMs,
];

const fn refuse(reason: Reason, cause: Cause) -> Result<(), Failure> {
    Err(Failure::with_cause(reason, cause))
}

/// Checks `parsed` with parameters (`bound` false) or with literals.
pub(super) fn validate(parsed: &Parsed, bound: bool) -> Result<(), Failure> {
    match parsed.shape {
        Shape::Point => equalities(&parsed.predicates, bound),
        Shape::History => {
            equalities(&parsed.predicates, bound)?;
            cursor(parsed.cursor.as_ref(), bound)
        }
        Shape::Count => {
            predicates(&parsed.predicates, bound)?;
            tenant_scope(&parsed.predicates)
        }
        Shape::Collection => {
            predicates(&parsed.predicates, bound)?;
            tenant_scope(&parsed.predicates)?;
            order(&parsed.order_by)?;
            cursor(parsed.cursor.as_ref(), bound)
        }
    }
}

/// The equalities of a point or history read, whose parser took no other.
fn equalities(predicates: &[Predicate], bound: bool) -> Result<(), Failure> {
    for predicate in predicates {
        if let Predicate::Eq(field, value) = predicate {
            comparison(field, value, bound)?;
        }
    }
    Ok(())
}

fn predicates(predicates: &[Predicate], bound: bool) -> Result<(), Failure> {
    for predicate in predicates {
        let field = predicate.field();
        match predicate {
            Predicate::TimeWindow(..) if !TIME_FIELDS.contains(field) => refuse(
                Reason::UnsupportedQueryShape,
                Cause::TimeWindowNonTimeField(field.clone()),
            ),
            _ if !field.is_valid() => refuse(Reason::UnsupportedField, Cause::InvalidMetadataKey),
            Predicate::Eq(_, value) => comparison(field, value, bound),
            Predicate::In(_, values) => in_values(field, values, bound),
            Predicate::Range(_, lower, upper) | Predicate::TimeWindow(_, lower, upper) => {
                range(field, lower, upper, bound)
            }
            Predicate::IsNull(_) | Predicate::IsMissing(_) => Ok(()),
        }?;
    }
    Ok(())
}

fn in_values(field: &Field, values: &[Value], bound: bool) -> Result<(), Failure> {
    for value in values {
        comparison(field, value, bound)?;
    }
    let distinct = values
        .iter()
        .enumerate()
        .all(|(index, value)| !values.iter().take(index).any(|earlier| earlier == value));
    // Elixir's `duplicate_predicate_value` has no code: invalid syntax.
    if distinct {
        Ok(())
    } else {
        refuse(Reason::InvalidSyntax, Cause::DuplicateInValue)
    }
}

fn range(field: &Field, lower: &Value, upper: &Value, bound: bool) -> Result<(), Failure> {
    comparison(field, lower, bound)?;
    comparison(field, upper, bound)?;
    if kind(lower) != kind(upper) {
        return refuse(Reason::InvalidParameterType, Cause::RangeBoundTypeMismatch);
    }
    if let (Value::Literal(lower), Value::Literal(upper)) = (lower, upper) {
        // Elixir's `invalid_predicate_range` has no code: invalid syntax.
        if compare(lower, upper) == Some(Ordering::Greater) {
            return refuse(Reason::InvalidSyntax, Cause::ReversedRange);
        }
    }
    Ok(())
}

/// The type tag a value carries: a literal's own, a parameter's declared.
const fn kind(value: &Value) -> u8 {
    match value {
        Value::Literal(Literal::Keyword(_)) | Value::Parameter(ValueType::Keyword, _) => 0,
        Value::Literal(Literal::Integer(_)) | Value::Parameter(ValueType::Integer, _) => 1,
        Value::Literal(Literal::Float(_)) => 2,
        Value::Literal(Literal::Boolean(_)) => 3,
        Value::Parameter(ValueType::Dynamic, _) => 4,
    }
}

/// Two literals of one type in order.
pub(in super::super) fn compare(left: &Literal, right: &Literal) -> Option<Ordering> {
    match (left, right) {
        (Literal::Keyword(left), Literal::Keyword(right)) => Some(left.cmp(right)),
        (Literal::Integer(left), Literal::Integer(right)) => Some(left.cmp(right)),
        (Literal::Float(left), Literal::Float(right)) => left.partial_cmp(right),
        (Literal::Boolean(left), Literal::Boolean(right)) => Some(left.cmp(right)),
        _ => None,
    }
}

const fn valid_name(name: &str) -> bool {
    !name.is_empty() && name.len() <= MAX_PARAMETER_NAME_BYTES
}

/// A value checked against its field: type, emptiness and size.
fn comparison(field: &Field, value: &Value, bound: bool) -> Result<(), Failure> {
    let literal = match value {
        Value::Parameter(_, name) if !bound && valid_name(name) => return Ok(()),
        Value::Parameter(..) => {
            return refuse(Reason::InvalidParameterType, Cause::ParameterNameTooLong);
        }
        Value::Literal(literal) => literal,
    };
    let expected = field.value_type();
    let typed = match literal {
        Literal::Keyword(_) => expected != ValueType::Integer,
        Literal::Integer(_) => expected != ValueType::Keyword,
        Literal::Float(number) => expected == ValueType::Dynamic && number.is_finite(),
        Literal::Boolean(_) => expected == ValueType::Dynamic,
    };
    if !typed {
        return refuse(
            Reason::InvalidParameterType,
            Cause::ParameterTypeMismatch(field.clone()),
        );
    }
    let Literal::Keyword(text) = literal else {
        return Ok(());
    };
    if text.is_empty() && expected == ValueType::Keyword {
        return refuse(
            Reason::InvalidParameterType,
            Cause::EmptyKeywordValue(field.clone()),
        );
    }
    let limit = match field {
        Field::PartitionKey => MAX_KEY_BYTES,
        Field::RunId => MAX_KEY_BYTES.saturating_sub(STATE_KEY_OVERHEAD),
        Field::Attribute(_) | Field::StateMeta(..) => MAX_METADATA_VALUE_BYTES,
        _ => MAX_TEXT_BYTES,
    };
    if text.len() > limit {
        refuse(Reason::QueryValueTooLarge, Cause::ValueTooLarge { limit })
    } else {
        Ok(())
    }
}

/// `require_tenant_scope/1`: one partition predicate, an equality.
fn tenant_scope(predicates: &[Predicate]) -> Result<(), Failure> {
    let mut partition = predicates
        .iter()
        .filter(|predicate| *predicate.field() == Field::PartitionKey);
    let cause = match (partition.next(), partition.next()) {
        (Some(Predicate::Eq(..)), None) => return Ok(()),
        (None, _) => Cause::MissingPartitionKey,
        (Some(_), None) => Cause::PartitionKeyNotEquality,
        (Some(_), Some(_)) => Cause::MultiplePartitionKeys,
    };
    refuse(Reason::UnsupportedQueryShape, cause)
}

fn order(order_by: &[(Field, Direction)]) -> Result<(), Failure> {
    for (index, (field, _)) in order_by.iter().enumerate() {
        if !field.is_valid() {
            return refuse(Reason::UnsupportedField, Cause::InvalidMetadataKey);
        }
        if field.is_metadata() {
            return refuse(Reason::UnsupportedQueryShape, Cause::OrderByMetadataField);
        }
        if field.value_type() != ValueType::Integer {
            return refuse(
                Reason::UnsupportedQueryShape,
                Cause::OrderByNonIntegerField(field.clone()),
            );
        }
        // Elixir's `duplicate_order_field` has no code: invalid syntax.
        if order_by
            .iter()
            .take(index)
            .any(|(earlier, _)| earlier == field)
        {
            return refuse(
                Reason::InvalidSyntax,
                Cause::DuplicateOrderField(field.clone()),
            );
        }
    }
    Ok(())
}

fn cursor(cursor: Option<&Value>, bound: bool) -> Result<(), Failure> {
    match cursor {
        None => Ok(()),
        Some(Value::Parameter(ValueType::Keyword, name)) if !bound && valid_name(name) => Ok(()),
        Some(Value::Parameter(..)) => {
            refuse(Reason::QueryCursorInvalid, Cause::ParameterNameTooLong)
        }
        Some(Value::Literal(Literal::Keyword(token))) if bound => {
            if token.len() > MAX_CURSOR_BYTES {
                refuse(Reason::QueryCursorTooLarge, Cause::CursorTooLarge)
            } else if token.len() < MIN_CURSOR_BYTES {
                refuse(Reason::QueryCursorInvalid, Cause::CursorTooShort)
            } else {
                Ok(())
            }
        }
        Some(_) => refuse(Reason::QueryCursorInvalid, Cause::CursorInvalidType),
    }
}
