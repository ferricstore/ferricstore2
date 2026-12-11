//! A stored value as a Flow's payload (audit gap G16): a read that returns
//! the payload resolves the reference on this shard, or marks it missing.

use wf_application::commands::flow::record::{Include, payload_fields};
use wf_application::commands::flow::term::Term;

use super::super::ShardState;

const PAYLOAD_FIELDS: [&[u8]; 4] = [
    b"payload",
    b"payload_size",
    b"payload_omitted",
    b"payload_missing",
];

pub(in crate::supervision::shard::state) fn payload_ref_of(
    entry: &super::super::Entry,
    include: &Include,
) -> Option<Vec<u8>> {
    if !include.payload {
        return None;
    }
    entry
        .meta
        .as_deref()
        .and_then(|meta| meta.payload_ref.clone())
}

impl ShardState {
    pub(in crate::supervision::shard::state) fn payload_ref_for(
        &self,
        key: &super::super::Key,
        include: &Include,
    ) -> Option<Vec<u8>> {
        if !include.payload {
            return None;
        }
        self.hot(key)
            .and_then(|entry| payload_ref_of(entry, include))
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
        let Term::Map(mut fields) = term else {
            return term;
        };
        fields.retain(|(name, _)| !PAYLOAD_FIELDS.contains(&name.as_slice()));
        let resolved = match self.value_bytes(now, &reference) {
            Some(bytes) => payload_fields(&bytes, include.max_bytes),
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
}
