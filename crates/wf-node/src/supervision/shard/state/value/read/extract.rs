//! Entry and retained value extraction helpers for [`super`] using the
//! shard-local [`ColdReader`] (avoiding shared `ColdStore` `RwLock` traffic).

use wf_application::commands::flow::record::{FlowMeta, RETAINED_NAMED, Retained};
use wf_application::commands::flow::term::Term;
use wf_application::commands::flow::value::{self, ValueRef};
use wf_domain::workflow::FlowValue;
use wf_storage::cold::{ColdReader, Location};

use super::super::super::Entry;

pub(in super::super) enum ReadOutcome {
    Missing,
    Bytes(Vec<u8>),
    Omitted(u64),
}

pub(super) fn outcome_from_bytes(bytes: &[u8], max_bytes: u64) -> ReadOutcome {
    let size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    if size > max_bytes {
        ReadOutcome::Omitted(size)
    } else {
        ReadOutcome::Bytes(bytes.to_vec())
    }
}

pub(super) fn outcome_to_term(reference: &[u8], outcome: ReadOutcome, max_bytes: u64) -> Term {
    match outcome {
        ReadOutcome::Missing => Term::Nil,
        ReadOutcome::Omitted(size) => value::omitted_term(reference, size),
        ReadOutcome::Bytes(bytes) => value::read_term_owned(reference, Some(bytes), max_bytes),
    }
}

fn read_flow_value(
    reader: &mut ColdReader,
    value: &FlowValue,
    max_bytes: u64,
) -> Option<ReadOutcome> {
    let size = u64::try_from(value.len()).unwrap_or(u64::MAX);
    if size > max_bytes {
        return Some(ReadOutcome::Omitted(size));
    }
    match value {
        FlowValue::Bytes(bytes) => Some(ReadOutcome::Bytes(bytes.clone())),
        FlowValue::OnDisk(place) => reader
            .read_with(
                Location {
                    file: place.file,
                    offset: place.offset,
                    length: place.length,
                },
                <[u8]>::to_vec,
            )
            .ok()
            .map(ReadOutcome::Bytes),
    }
}

fn read_retained(reader: &mut ColdReader, kept: &Retained, max_bytes: u64) -> Option<ReadOutcome> {
    let size = match kept {
        Retained::Bytes(bytes) => u64::try_from(bytes.len()).unwrap_or(u64::MAX),
        Retained::Stored(stored) => u64::from(stored.length),
    };
    if size > max_bytes {
        return Some(ReadOutcome::Omitted(size));
    }
    match kept {
        Retained::Bytes(bytes) => Some(ReadOutcome::Bytes(bytes.clone())),
        Retained::Stored(stored) => reader
            .read_with(
                Location {
                    file: stored.file,
                    offset: stored.offset,
                    length: stored.length,
                },
                <[u8]>::to_vec,
            )
            .ok()
            .map(ReadOutcome::Bytes),
    }
}

pub(super) fn extract_from_entry(
    entry: &Entry,
    defaults: &FlowMeta,
    reader: &mut ColdReader,
    target: &ValueRef,
    max_bytes: u64,
) -> Option<ReadOutcome> {
    match target {
        ValueRef::Flow { kind, version, .. } => {
            let meta = entry.meta.as_deref().unwrap_or(defaults);
            let record = &entry.record;
            let (current, stored) = match *kind {
                b'p' => (record.payload(), meta.payload_version),
                b'r' => (record.result(), meta.result_version),
                _ => (record.error(), meta.error_version),
            };
            if stored == *version {
                current.and_then(|value| read_flow_value(reader, value, max_bytes))
            } else {
                // A replaced version (ADR-016 phase C), on disk or not.
                meta.retained(*kind, b"", *version)
                    .and_then(|kept| read_retained(reader, kept, max_bytes))
            }
        }
        ValueRef::Named { name, version, .. } => {
            let meta = entry.meta.as_deref()?;
            match meta.values.get(name) {
                Some(value) if value.version == *version => {
                    let size = u64::try_from(value.bytes.len()).unwrap_or(u64::MAX);
                    if size > max_bytes {
                        Some(ReadOutcome::Omitted(size))
                    } else {
                        Some(ReadOutcome::Bytes(value.bytes.clone()))
                    }
                }
                _ => meta
                    .retained(RETAINED_NAMED, name, *version)
                    .and_then(|kept| read_retained(reader, kept, max_bytes)),
            }
        }
        ValueRef::Shared => None,
    }
}

pub(in super::super::super) fn owner_of(target: &ValueRef) -> Option<&[u8]> {
    match target {
        ValueRef::Flow { id, .. } => Some(id.as_slice()),
        ValueRef::Named { owner, .. } => Some(owner.as_slice()),
        ValueRef::Shared => None,
    }
}
