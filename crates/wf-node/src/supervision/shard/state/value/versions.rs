//! Payload, result and error versions, current or kept (ADR-016 phase C),
//! as history with `values: true` shows them.

use std::borrow::Cow;
use wf_application::commands::flow::history::{EncodedValuePair, encode_value_pair_into};
use wf_application::commands::flow::record::{
    FlowMeta, RETAINED_ERROR, RETAINED_PAYLOAD, RETAINED_RESULT, Retained, hydrated, omitted,
};

use wf_application::commands::flow::term::Term;
use wf_domain::workflow::WorkflowRecord;
use wf_storage::cold::ColdStore;

use super::super::super::image;
use super::super::Map;

/// Per-`FLOW.HISTORY` cache of hydrated value fields keyed by `(kind, version)`
/// so unchanged payload/result/error blobs referenced by multiple events read
/// disk at most once.
pub(in crate::supervision::shard::state) type ValueCache =
    Map<(u8, u64), Option<[(&'static str, Term); 2]>>;

/// Per-`FLOW.HISTORY` cache of pre-encoded FSNP map-entry bytes keyed by
/// `(kind, version)` for direct zero-`Term` history serialization.
pub(in crate::supervision::shard::state) type EncodedValueCache =
    Map<(u8, u64), Option<EncodedValuePair>>;

/// The stored bytes of a payload, result or error version, current or kept
/// (ADR-016 phase C), read from `store` when on disk (phase D).
pub(in crate::supervision::shard::state) fn version_bytes<'a>(
    (record, meta): (&'a WorkflowRecord, &'a FlowMeta),
    store: &ColdStore,
    kind: u8,
    version: u64,
) -> Option<Cow<'a, [u8]>> {
    let (current, stored) = match kind {
        RETAINED_PAYLOAD => (record.payload(), meta.payload_version),
        RETAINED_RESULT => (record.result(), meta.result_version),
        _ => (record.error(), meta.error_version),
    };
    match current {
        Some(value) if stored == version => image::value_bytes(store, value),
        _ => meta
            .retained(kind, b"", version)
            .and_then(|kept| image::kept_bytes(store, kept)),
    }
}

fn hydrate_version(
    (record, meta): (&WorkflowRecord, &FlowMeta),
    store: &ColdStore,
    (name, kind, version): (&str, u8, u64),
    max_bytes: u64,
) -> Option<[(&'static str, Term); 2]> {
    let (current, stored) = match kind {
        RETAINED_PAYLOAD => (record.payload(), meta.payload_version),
        RETAINED_RESULT => (record.result(), meta.result_version),
        _ => (record.error(), meta.error_version),
    };
    match current {
        Some(value) if stored == version => {
            if u64::try_from(value.len()).unwrap_or(u64::MAX) > max_bytes {
                return Some(omitted(name, value.len()));
            }
            let bytes = image::value_bytes(store, value)?;
            Some(hydrated(name, &bytes, max_bytes))
        }
        _ => {
            let kept = meta.retained(kind, b"", version)?;
            let len = match kept {
                Retained::Bytes(bytes) => bytes.len(),
                Retained::Stored(stored) => usize::try_from(stored.length).unwrap_or(usize::MAX),
            };
            if u64::try_from(len).unwrap_or(u64::MAX) > max_bytes {
                return Some(omitted(name, len));
            }
            let bytes = image::kept_bytes(store, kept)?;
            Some(hydrated(name, &bytes, max_bytes))
        }
    }
}

/// A history event with the payload, result and error it named, as
/// `FLOW.HISTORY values: true` shows them.
pub(in crate::supervision::shard::state) fn with_values(
    event: Term,
    (record, meta): (&WorkflowRecord, &FlowMeta),
    store: &ColdStore,
    (refs, max_bytes): ([Option<u64>; 3], u64),
    cache: &mut ValueCache,
) -> Term {
    let Term::List(mut parts) = event else {
        return event;
    };
    if let Some(Term::Map(fields)) = parts.get_mut(1) {
        let kinds = [
            ("payload", RETAINED_PAYLOAD),
            ("result", RETAINED_RESULT),
            ("error", RETAINED_ERROR),
        ];
        for ((name, kind), version) in kinds.into_iter().zip(refs) {
            // A replaced version is kept while an event names it
            // (ADR-069), so each is here; it is shown as Elixir's history
            // hydration shows it: the value and its size, omitted above
            // `max_bytes` (G36).
            let Some(v) = version else {
                continue;
            };
            let entry = cache.entry((kind, v)).or_insert_with(|| {
                hydrate_version((record, meta), store, (name, kind, v), max_bytes)
            });
            if let Some(pair) = entry {
                fields.extend(
                    pair.iter()
                        .map(|(field, value)| (field.as_bytes().to_vec(), value.clone())),
                );
            }
        }
    }
    Term::List(parts)
}

/// Resolves optional pre-encoded `[payload, result, error]` FSNP value pairs
/// for one history event, caching encoded bytes per `(kind, version)`.
pub(in crate::supervision::shard::state) fn hydrate_encoded_values(
    (record, meta): (&WorkflowRecord, &FlowMeta),
    store: &ColdStore,
    (refs, max_bytes): ([Option<u64>; 3], u64),
    cache: &mut EncodedValueCache,
    out: &mut [Option<EncodedValuePair>; 3],
) {
    let kinds = [
        ("payload", RETAINED_PAYLOAD),
        ("result", RETAINED_RESULT),
        ("error", RETAINED_ERROR),
    ];
    for (((name, kind), version), slot) in kinds.into_iter().zip(refs).zip(out.iter_mut()) {
        let Some(v) = version else {
            continue;
        };
        let entry = cache.entry((kind, v)).or_insert_with(|| {
            let pair = hydrate_version((record, meta), store, (name, kind, v), max_bytes)?;
            encode_value_pair_into(&pair)
        });
        slot.clone_from(entry);
    }
}
