//! Direct row and projection materialization from [`RowRef`] without
//! constructing an intermediate 35-field [`View::term`](super::super::super::record::View::term).

use super::super::super::create::MaxActive;
use super::super::super::meta;
use super::super::super::term::Term;
use super::super::answer;
use super::super::field::{Field, Selector};
use super::{AttrSource, RowRef, StateMetaSource, wire};

fn max_active_term(value: MaxActive) -> Term {
    match value {
        MaxActive::Ms(ms) => Term::int(ms),
        MaxActive::Infinity => Term::text("infinity"),
    }
}

fn attributes_term(source: AttrSource<'_>) -> Option<Term> {
    match source {
        AttrSource::None => None,
        AttrSource::Map(attrs) if attrs.is_empty() => None,
        AttrSource::Map(attrs) => Some(meta::attributes_term(attrs)),
        AttrSource::Wire(bytes) if wire::map_is_empty(bytes) => None,
        AttrSource::Wire(bytes) => wire::decode(bytes),
    }
}

fn state_meta_term(source: StateMetaSource<'_>) -> Option<Term> {
    match source {
        StateMetaSource::None => None,
        StateMetaSource::Map(sm) if sm.is_empty() => None,
        StateMetaSource::Map(sm) => Some(meta::state_meta_term(sm)),
        StateMetaSource::Wire(bytes) if wire::map_is_empty(bytes) => None,
        StateMetaSource::Wire(bytes) => wire::decode(bytes),
    }
}

fn attribute_value_term(source: AttrSource<'_>, name: &str) -> Option<Term> {
    match source {
        AttrSource::None => None,
        AttrSource::Map(attrs) => attrs.get(name).cloned(),
        AttrSource::Wire(bytes) => wire::map_get(bytes, name.as_bytes()).and_then(wire::decode),
    }
}

fn state_meta_value_term(source: StateMetaSource<'_>, state: &str, name: &str) -> Option<Term> {
    match source {
        StateMetaSource::None => None,
        StateMetaSource::Map(sm) => sm.get(state).and_then(|inner| inner.get(name)).cloned(),
        StateMetaSource::Wire(bytes) => {
            wire::state_meta_get(bytes, state.as_bytes(), name.as_bytes()).and_then(wire::decode)
        }
    }
}

fn builtin_term(row: &RowRef<'_>, field: &Field) -> Option<Term> {
    match field {
        Field::Attempts => Some(Term::int(row.attempts)),
        Field::CorrelationId => Some(Term::optional_bin(row.correlation_id)),
        Field::CreatedAtMs => Some(Term::int(row.created_at_ms)),
        Field::RunId => Some(Term::Bin(row.id.to_vec())),
        Field::LeaseDeadlineMs => Some(Term::int(row.lease_deadline_ms)),
        Field::MaxActiveMs => row.max_active_ms.map(max_active_term),
        Field::NextRunAtMs => Some(Term::optional_int(row.next_run_at_ms)),
        Field::ParentFlowId => Some(Term::optional_bin(row.parent_flow_id)),
        Field::PartitionKey => Some(Term::Bin(row.partition_key.to_vec())),
        Field::Priority => Some(Term::Int(i64::from(row.priority))),
        Field::RootFlowId => Some(Term::Bin(row.root_flow_id.unwrap_or(row.id).to_vec())),
        Field::RunState => Some(Term::optional_bin(row.run_state)),
        Field::State => Some(Term::Bin(row.state.to_vec())),
        Field::Type => Some(Term::Bin(row.flow_type.to_vec())),
        Field::UpdatedAtMs => Some(Term::int(row.updated_at_ms)),
        Field::Version => Some(Term::int(row.version)),
        Field::EventId | Field::Attribute(_) | Field::StateMeta(..) => None,
    }
}

/// Emits the full sorted 18-field query row directly (matching `run::row` on
/// `View::term(&Include::default())` byte-for-byte in alphabetical key order).
fn full_row(row: &RowRef<'_>) -> Term {
    let mut out: Vec<(Vec<u8>, Term)> = Vec::with_capacity(18);
    out.push((b"attempts".to_vec(), Term::int(row.attempts)));
    if let Some(attrs) = attributes_term(row.attributes) {
        out.push((b"attributes".to_vec(), attrs));
    }
    out.push((
        b"correlation_id".to_vec(),
        Term::optional_bin(row.correlation_id),
    ));
    out.push((b"created_at_ms".to_vec(), Term::int(row.created_at_ms)));
    out.push((b"id".to_vec(), Term::Bin(row.id.to_vec())));
    out.push((
        b"lease_deadline_ms".to_vec(),
        Term::int(row.lease_deadline_ms),
    ));
    if let Some(max_active) = row.max_active_ms {
        out.push((b"max_active_ms".to_vec(), max_active_term(max_active)));
    }
    out.push((
        b"next_run_at_ms".to_vec(),
        Term::optional_int(row.next_run_at_ms),
    ));
    out.push((
        b"parent_flow_id".to_vec(),
        Term::optional_bin(row.parent_flow_id),
    ));
    out.push((
        b"partition_key".to_vec(),
        Term::Bin(row.partition_key.to_vec()),
    ));
    out.push((b"priority".to_vec(), Term::Int(i64::from(row.priority))));
    out.push((
        b"root_flow_id".to_vec(),
        Term::Bin(row.root_flow_id.unwrap_or(row.id).to_vec()),
    ));
    out.push((b"run_state".to_vec(), Term::optional_bin(row.run_state)));
    out.push((b"state".to_vec(), Term::Bin(row.state.to_vec())));
    if let Some(sm) = state_meta_term(row.state_meta) {
        out.push((b"state_meta".to_vec(), sm));
    }
    out.push((b"type".to_vec(), Term::Bin(row.flow_type.to_vec())));
    out.push((b"updated_at_ms".to_vec(), Term::int(row.updated_at_ms)));
    out.push((b"version".to_vec(), Term::int(row.version)));
    Term::Map(out)
}

/// Materializes `row` as a full query row or only the requested `projection`
/// selectors.
#[must_use]
pub fn project_row(row: &RowRef<'_>, projection: Option<&[Selector]>) -> Term {
    let Some(selectors) = projection else {
        return full_row(row);
    };
    let mut out: Vec<(Vec<u8>, Term)> = Vec::with_capacity(selectors.len());
    for selector in selectors {
        match selector {
            Selector::Field(Field::Attribute(name)) => {
                if let Some(val) = attribute_value_term(row.attributes, name) {
                    answer::put_path(&mut out, &[b"attributes", name.as_bytes()], val);
                }
            }
            Selector::Field(Field::StateMeta(state, name)) => {
                if let Some(val) = state_meta_value_term(row.state_meta, state, name) {
                    answer::put_path(
                        &mut out,
                        &[b"state_meta", state.as_bytes(), name.as_bytes()],
                        val,
                    );
                }
            }
            Selector::Field(field) => {
                if let (Some(key), Some(val)) = (field.record_key(), builtin_term(row, field)) {
                    answer::put_path(&mut out, &[key.as_bytes()], val);
                }
            }
            Selector::Attributes => {
                if let Some(attrs) = attributes_term(row.attributes) {
                    answer::put_path(&mut out, &[b"attributes"], attrs);
                }
            }
            Selector::StateMeta => {
                if let Some(sm) = state_meta_term(row.state_meta) {
                    answer::put_path(&mut out, &[b"state_meta"], sm);
                }
            }
            Selector::EventId | Selector::Fields | Selector::EventField(_) => {}
        }
    }
    out.sort_by(|left, right| left.0.cmp(&right.0));
    Term::Map(out)
}
