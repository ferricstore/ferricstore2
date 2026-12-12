//! Zero-`Term` query predicate evaluation, stack sort keys, bounded top-k
//! selection, native walk, and direct projection for hot entries, cold stubs,
//! and zero-copy cold image scans (ADR-014 step 12).

mod encode;
mod project;
mod sort;
#[cfg(test)]
mod tests;
mod walk;
mod wire;

pub use encode::{EncodedQuery, RowSlab, WireFormat, encode_count, encode_page, encode_row_into};
pub use project::project_row;
pub use sort::{BoundedTopK, OrderPrefix, SmallSortKey};
pub use walk::{NativeWalk, finish_events_page, finish_page, open_event_cursor};
pub use wire::split_wire_term;

use std::cmp::Ordering;

use super::super::create::MaxActive;
use super::super::meta::{Attributes, StateMeta};
use super::super::term::Term;
use super::Query;
use super::field::{Field, Selector};
use super::fql::{Literal, Predicate, Shape, Value};

/// Where a row's `attributes` live: absent, an in-memory map, or borrowed
/// wire `Term::Map` bytes inside a cold image.
#[derive(Clone, Copy)]
pub enum AttrSource<'a> {
    /// No attributes present.
    None,
    /// In-memory attributes map on a hot Flow.
    Map(&'a Attributes),
    /// Borrowed `Term::Map` wire bytes inside a cold Flow image.
    Wire(&'a [u8]),
}

/// Where a row's `state_meta` lives.
#[derive(Clone, Copy)]
pub enum StateMetaSource<'a> {
    /// No state metadata present.
    None,
    /// In-memory state metadata on a hot Flow.
    Map(&'a StateMeta),
    /// Borrowed `Term::Map` wire bytes inside a cold Flow image.
    Wire(&'a [u8]),
}

/// Borrowed view of all 18 FQL1 run fields for predicate evaluation, sort-key
/// extraction, and winning-row projection without building `View::term()`.
#[derive(Clone, Copy)]
pub struct RowRef<'a> {
    /// Flow id (`run_id`).
    pub id: &'a [u8],
    /// Partition name.
    pub partition_key: &'a [u8],
    /// Workflow type.
    pub flow_type: &'a [u8],
    /// Current state.
    pub state: &'a [u8],
    /// Record version.
    pub version: u64,
    /// Claim priority.
    pub priority: u8,
    /// Creation timestamp (ms).
    pub created_at_ms: u64,
    /// Last update timestamp (ms).
    pub updated_at_ms: u64,
    /// Scheduled next run timestamp (ms), if any.
    pub next_run_at_ms: Option<u64>,
    /// Active lease deadline (ms), `0` when unleased.
    pub lease_deadline_ms: u64,
    /// Claim attempts count.
    pub attempts: u64,
    /// Opaque run state bytes, if any.
    pub run_state: Option<&'a [u8]>,
    /// Active-time limit, if set.
    pub max_active_ms: Option<MaxActive>,
    /// Parent Flow id, if any.
    pub parent_flow_id: Option<&'a [u8]>,
    /// Root Flow id (`None` defaults to `id`).
    pub root_flow_id: Option<&'a [u8]>,
    /// Correlation id, if any.
    pub correlation_id: Option<&'a [u8]>,
    /// Attributes source.
    pub attributes: AttrSource<'a>,
    /// State metadata source.
    pub state_meta: StateMetaSource<'a>,
}

/// In-RAM fields available on a 64-byte cold `Stub` + catalog key (cold Flows
/// are strictly terminal, so `lease_deadline_ms` is always `0`).
#[derive(Clone, Copy)]
pub struct StubRow<'a> {
    /// Flow id (`run_id`).
    pub id: &'a [u8],
    /// Partition name.
    pub partition_key: &'a [u8],
    /// Workflow type.
    pub flow_type: &'a [u8],
    /// Terminal state.
    pub state: &'a [u8],
    /// Claim priority.
    pub priority: u8,
    /// Last update timestamp (ms).
    pub updated_at_ms: u64,
}

/// Whether `field` is known purely from an in-memory cold `Stub` + `Key`.
#[must_use]
pub const fn is_stub_field(field: &Field) -> bool {
    matches!(
        field,
        Field::PartitionKey
            | Field::RunId
            | Field::Type
            | Field::State
            | Field::Priority
            | Field::UpdatedAtMs
            | Field::LeaseDeadlineMs
    )
}

/// Whether every predicate in `query` can be evaluated purely on a `StubRow`.
#[must_use]
pub fn is_stub_only_predicates(query: &Query) -> bool {
    query.predicates.iter().all(|p| is_stub_field(p.field()))
}

/// Whether every `order_by` field in `query` can be evaluated on a `StubRow`.
#[must_use]
pub fn is_stub_only_order(query: &Query) -> bool {
    query.order_by.iter().all(|(field, _)| is_stub_field(field))
}

/// Whether evaluating predicates or projecting `query` can inspect `state_meta`.
#[must_use]
pub fn needs_state_meta(query: &Query) -> bool {
    if query
        .predicates
        .iter()
        .any(|p| matches!(p.field(), Field::StateMeta(..)))
    {
        return true;
    }
    if query.shape == Shape::Count {
        return false;
    }
    query.projection.as_deref().is_none_or(|selectors| {
        selectors.iter().any(|s| {
            matches!(
                s,
                Selector::StateMeta | Selector::Field(Field::StateMeta(..))
            )
        })
    })
}

#[derive(Clone, Copy)]
pub(super) enum Scalar<'a> {
    Nil,
    Int(i64),
    Bin(&'a [u8]),
}

fn sat_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn opt_bin(value: Option<&[u8]>) -> Scalar<'_> {
    value.map_or(Scalar::Nil, Scalar::Bin)
}

pub(super) fn builtin_scalar<'a>(row: &RowRef<'a>, field: &Field) -> Option<Scalar<'a>> {
    match field {
        Field::PartitionKey => Some(Scalar::Bin(row.partition_key)),
        Field::RunId => Some(Scalar::Bin(row.id)),
        Field::Type => Some(Scalar::Bin(row.flow_type)),
        Field::State => Some(Scalar::Bin(row.state)),
        Field::Version => Some(Scalar::Int(sat_i64(row.version))),
        Field::Priority => Some(Scalar::Int(i64::from(row.priority))),
        Field::CreatedAtMs => Some(Scalar::Int(sat_i64(row.created_at_ms))),
        Field::UpdatedAtMs => Some(Scalar::Int(sat_i64(row.updated_at_ms))),
        Field::NextRunAtMs => Some(
            row.next_run_at_ms
                .map_or(Scalar::Nil, |v| Scalar::Int(sat_i64(v))),
        ),
        Field::LeaseDeadlineMs => Some(Scalar::Int(sat_i64(row.lease_deadline_ms))),
        Field::Attempts => Some(Scalar::Int(sat_i64(row.attempts))),
        Field::RunState => Some(opt_bin(row.run_state)),
        Field::MaxActiveMs => row.max_active_ms.map(|v| match v {
            MaxActive::Ms(ms) => Scalar::Int(sat_i64(ms)),
            MaxActive::Infinity => Scalar::Bin(b"infinity"),
        }),
        Field::ParentFlowId => Some(opt_bin(row.parent_flow_id)),
        Field::RootFlowId => Some(Scalar::Bin(row.root_flow_id.unwrap_or(row.id))),
        Field::CorrelationId => Some(opt_bin(row.correlation_id)),
        Field::EventId | Field::Attribute(_) | Field::StateMeta(..) => None,
    }
}

pub(super) fn stub_scalar<'a>(row: &StubRow<'a>, field: &Field) -> Option<Scalar<'a>> {
    match field {
        Field::PartitionKey => Some(Scalar::Bin(row.partition_key)),
        Field::RunId => Some(Scalar::Bin(row.id)),
        Field::Type => Some(Scalar::Bin(row.flow_type)),
        Field::State => Some(Scalar::Bin(row.state)),
        Field::Priority => Some(Scalar::Int(i64::from(row.priority))),
        Field::UpdatedAtMs => Some(Scalar::Int(sat_i64(row.updated_at_ms))),
        Field::LeaseDeadlineMs => Some(Scalar::Int(0)),
        _ => None,
    }
}

fn bound(value: &Value) -> Option<&Literal> {
    match value {
        Value::Literal(literal) => Some(literal),
        Value::Parameter(..) => None,
    }
}

fn scalar_same(actual: Scalar<'_>, expected: &Literal) -> bool {
    match (actual, expected) {
        (Scalar::Bin(a), Literal::Keyword(b)) => a == b.as_slice(),
        (Scalar::Int(a), Literal::Integer(b)) => a == *b,
        _ => false,
    }
}

fn scalar_cmp(actual: Scalar<'_>, expected: &Literal) -> Option<Ordering> {
    match (actual, expected) {
        (Scalar::Bin(a), Literal::Keyword(b)) => Some(a.cmp(b.as_slice())),
        (Scalar::Int(a), Literal::Integer(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

fn matches_scalar(fetched: Option<Scalar<'_>>, predicate: &Predicate) -> bool {
    match predicate {
        Predicate::IsNull(_) => matches!(fetched, Some(Scalar::Nil)),
        Predicate::IsMissing(_) => fetched.is_none(),
        Predicate::Eq(_, value) => fetched
            .zip(bound(value))
            .is_some_and(|(actual, expected)| scalar_same(actual, expected)),
        Predicate::In(_, values) => fetched.is_some_and(|actual| {
            values
                .iter()
                .filter_map(bound)
                .any(|expected| scalar_same(actual, expected))
        }),
        Predicate::Range(_, lower, upper) | Predicate::TimeWindow(_, lower, upper) => {
            let inclusive = matches!(predicate, Predicate::Range(..));
            match (fetched, bound(lower), bound(upper)) {
                (Some(actual), Some(lo), Some(hi)) => {
                    let above = scalar_cmp(actual, lo).is_some_and(Ordering::is_ge);
                    let below = scalar_cmp(actual, hi)
                        .is_some_and(|ord| ord.is_lt() || (inclusive && ord.is_eq()));
                    above && below
                }
                _ => false,
            }
        }
    }
}

fn term_same(actual: &Term, expected: &Literal) -> bool {
    match (actual, expected) {
        (Term::Bin(a), Literal::Keyword(b)) => a == b,
        (Term::Int(a), Literal::Integer(b)) => a == b,
        (Term::Float(a), Literal::Float(b)) => a.partial_cmp(b) == Some(Ordering::Equal),
        (Term::Bool(a), Literal::Boolean(b)) => a == b,
        _ => false,
    }
}

fn term_cmp(actual: &Term, expected: &Literal) -> Option<Ordering> {
    match (actual, expected) {
        (Term::Bin(a), Literal::Keyword(b)) => Some(a.cmp(b)),
        (Term::Int(a), Literal::Integer(b)) => Some(a.cmp(b)),
        (Term::Float(a), Literal::Float(b)) => a.partial_cmp(b),
        (Term::Bool(a), Literal::Boolean(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

fn held_items(term: &Term) -> &[Term] {
    match term {
        Term::List(items) => items.as_slice(),
        other => std::slice::from_ref(other),
    }
}

fn matches_term(fetched: Option<&Term>, predicate: &Predicate) -> bool {
    match predicate {
        Predicate::IsNull(_) => fetched == Some(&Term::Nil),
        Predicate::IsMissing(_) => fetched.is_none(),
        Predicate::Eq(_, value) => fetched.zip(bound(value)).is_some_and(|(actual, expected)| {
            held_items(actual)
                .iter()
                .any(|item| term_same(item, expected))
        }),
        Predicate::In(_, values) => fetched.is_some_and(|actual| {
            held_items(actual).iter().any(|item| {
                values
                    .iter()
                    .filter_map(bound)
                    .any(|expected| term_same(item, expected))
            })
        }),
        Predicate::Range(_, lower, upper) | Predicate::TimeWindow(_, lower, upper) => {
            let inclusive = matches!(predicate, Predicate::Range(..));
            match (fetched, bound(lower), bound(upper)) {
                (Some(actual), Some(lo), Some(hi)) => held_items(actual).iter().any(|item| {
                    let above = term_cmp(item, lo).is_some_and(Ordering::is_ge);
                    let below = term_cmp(item, hi)
                        .is_some_and(|ord| ord.is_lt() || (inclusive && ord.is_eq()));
                    above && below
                }),
                _ => false,
            }
        }
    }
}

fn matches_attr(source: AttrSource<'_>, name: &str, predicate: &Predicate) -> bool {
    match source {
        AttrSource::None => matches_term(None, predicate),
        AttrSource::Map(attrs) => matches_term(attrs.get(name), predicate),
        AttrSource::Wire(bytes) => {
            wire::matches_wire(wire::map_get(bytes, name.as_bytes()), predicate)
        }
    }
}

fn matches_state_meta(
    source: StateMetaSource<'_>,
    state: &str,
    name: &str,
    predicate: &Predicate,
) -> bool {
    match source {
        StateMetaSource::None => matches_term(None, predicate),
        StateMetaSource::Map(sm) => {
            matches_term(sm.get(state).and_then(|m| m.get(name)), predicate)
        }
        StateMetaSource::Wire(bytes) => wire::matches_wire(
            wire::state_meta_get(bytes, state.as_bytes(), name.as_bytes()),
            predicate,
        ),
    }
}

/// Evaluates all predicates of `query` against `row` with zero allocations.
#[must_use]
pub fn satisfies_row(query: &Query, row: &RowRef<'_>) -> bool {
    query
        .predicates
        .iter()
        .all(|predicate| match predicate.field() {
            Field::Attribute(name) => matches_attr(row.attributes, name, predicate),
            Field::StateMeta(state, name) => {
                matches_state_meta(row.state_meta, state, name, predicate)
            }
            builtin => matches_scalar(builtin_scalar(row, builtin), predicate),
        })
}

/// Evaluates all stub-evaluable predicates of `query` against `stub` in RAM
/// before touching cold disk storage.
#[must_use]
pub fn satisfies_stub(query: &Query, stub: &StubRow<'_>) -> bool {
    query.predicates.iter().all(|predicate| {
        if !is_stub_field(predicate.field()) {
            return true;
        }
        matches_scalar(stub_scalar(stub, predicate.field()), predicate)
    })
}
