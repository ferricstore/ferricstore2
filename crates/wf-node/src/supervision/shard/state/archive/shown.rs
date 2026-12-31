//! What a client is told of a Flow in a pack (ADR-068, decision 12): what
//! `FLOW.GET` told of it when it was here, with the values that its pack has.

use std::collections::BTreeMap;
use std::fmt;

use wf_application::commands::flow::record::{FlowMeta, Include, Values, View};
use wf_application::commands::flow::{Term, history};

use super::super::cold::form::image_parts;
use super::super::value::{
    ReadOutcome, attached_with, outcome_from_bytes, payload_ref_of, payload_with, requested_refs,
};
use super::body::parts;

#[cfg(test)]
mod tests;

/// How much of a Flow is asked for.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Ask {
    /// How many of its last events.
    pub(crate) events: usize,
    /// The longest value.
    pub(crate) max_bytes: u64,
    /// The node's retention: a Flow that has no other names none.
    pub(crate) retention_ms: u64,
}

/// Why a Flow of a pack cannot be told.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Unshown {
    /// A later release wrote it in a form that this one does not read.
    Newer,
    /// It is not what a node wrote.
    Damaged,
}

impl fmt::Display for Unshown {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Newer => "a later release wrote the Flow",
            Self::Damaged => "the Flow is not what was written",
        })
    }
}

/// The fields of the Flow of `body`, as a `FLOW.GET` with its payload and all its
/// values told them, and `history` when events are asked for.
pub(crate) fn shown(body: &[u8], ask: Ask) -> Result<Vec<(Vec<u8>, Term)>, Unshown> {
    let body = parts(body)?;
    let (flow, events) = image_parts(body.image).ok_or(Unshown::Damaged)?;
    let include = Include {
        payload: true,
        max_bytes: ask.max_bytes,
        values: Values::All,
        value_max_bytes: Some(ask.max_bytes),
    };
    let defaults = FlowMeta {
        retention_ttl_ms: ask.retention_ms,
        ..FlowMeta::default()
    };
    let meta = flow.meta.as_ref();
    let view = View {
        record: &flow.record,
        partition: &flow.partition,
        priority: flow.priority,
        meta: meta.unwrap_or(&defaults),
        indexed_state_meta: None,
    };
    let packed: BTreeMap<_, _> = body.values.into_iter().collect();
    let attached = requested_refs(meta, &include.values);
    let mut term = attached_with(
        view.term(&include),
        attached,
        &include,
        |reference, limit| match packed.get(reference) {
            Some(bytes) => outcome_from_bytes(bytes, limit),
            None => ReadOutcome::Missing,
        },
    );
    if let Some(reference) = payload_ref_of(meta, &include) {
        let bytes = packed.get(reference.as_slice()).copied();
        term = payload_with(term, bytes, &include);
    }
    let Term::Map(mut fields) = term else {
        return Err(Unshown::Damaged);
    };
    if ask.events > 0 {
        let events = events.last_n(ask.events);
        let events = events
            .iter()
            .map(|event| history::event_term(event, view.record, view.partition, view.meta));
        fields.push((b"history".to_vec(), Term::List(events.collect())));
    }
    Ok(fields)
}
