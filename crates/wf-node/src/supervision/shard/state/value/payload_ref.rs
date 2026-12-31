//! A stored value as a Flow's payload (audit gap G16): a read that returns
//! the payload resolves the reference on this shard, or marks it missing.

use wf_application::commands::flow::record::{FlowMeta, Include, Values, payload_fields};
use wf_application::commands::flow::term::Term;

use super::super::ShardState;

const PAYLOAD_FIELDS: [&[u8]; 4] = [
    b"payload",
    b"payload_size",
    b"payload_omitted",
    b"payload_missing",
];

pub(in crate::supervision::shard::state) fn payload_ref_of(
    meta: Option<&FlowMeta>,
    include: &Include,
) -> Option<Vec<u8>> {
    if !include.payload {
        return None;
    }
    meta.and_then(|meta| meta.payload_ref.clone())
}

/// `term` with the payload its Flow names by reference, or a mark that it is
/// missing when there are no `bytes` of it.
pub(in crate::supervision::shard::state) fn payload_with(
    term: Term,
    bytes: Option<&[u8]>,
    include: &Include,
) -> Term {
    let Term::Map(mut fields) = term else {
        return term;
    };
    fields.retain(|(name, _)| !PAYLOAD_FIELDS.contains(&name.as_slice()));
    let resolved = match bytes {
        Some(bytes) => payload_fields(bytes, include.max_bytes),
        None => vec![
            ("payload", Term::Nil),
            ("payload_missing", Term::Bool(true)),
        ],
    };
    fields.extend(
        resolved
            .into_iter()
            .map(|(name, value)| (name.as_bytes().to_vec(), value)),
    );
    Term::Map(fields)
}

impl ShardState {
    /// The claimed Flow's `term` with what `include` asks for and the Flow
    /// only names by reference: attached values and its payload.
    pub(in crate::supervision::shard::state) fn with_references(
        &mut self,
        key: &super::super::Key,
        term: Term,
        now: u64,
        include: &Include,
    ) -> Term {
        if !include.payload && include.values == Values::None {
            return term;
        }
        let Some(entry) = self.hot(key) else {
            return term;
        };
        let meta = entry.meta.as_deref();
        let attached = super::requested_refs(meta, &include.values);
        let payload_ref = payload_ref_of(meta, include);
        let term = self.with_attached(term, now, attached, include);
        self.with_payload_ref(term, now, payload_ref, include)
    }

    /// `term` with the payload its Flow names by reference, when the read
    /// returns payloads.
    pub(in crate::supervision::shard::state) fn with_payload_ref(
        &mut self,
        term: Term,
        now: u64,
        reference: Option<Vec<u8>>,
        include: &Include,
    ) -> Term {
        let Some(reference) = reference.filter(|_| include.payload) else {
            return term;
        };
        payload_with(term, self.value_bytes(now, &reference).as_deref(), include)
    }
}
