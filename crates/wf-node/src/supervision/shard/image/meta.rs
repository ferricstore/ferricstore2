//! The image of a Flow's fields beyond its lifecycle record (ADR-014).
//!
//! Layout: lineage ids as optional binaries, retention, the active-time
//! limit (`0` none, `1` milliseconds, `2` infinity), history caps,
//! attributes and state metadata as [`Term`] maps, named values (count, then
//! name, version and bytes), the payload, result and error versions, then
//! the terminal retention override and removal time as optional integers,
//! then the signal idempotency keys (count, then key and digest), then the
//! child groups as a [`Term`] map of each group's reply form, the error
//! kind, the rewind target, the policy-indexed attribute names (count,
//! then names) and state metadata key, the effects and governance
//! ledger as an optional binary of their own encoding, the attached
//! references, the kept value versions, the payload reference and the count of
//! releases.

#[cfg(test)]
mod tests;

use std::borrow::Cow;

use wf_application::commands::flow::Term;
use wf_application::commands::flow::children::ChildGroup;
use wf_application::commands::flow::create::MaxActive;
use wf_application::commands::flow::effect::Governance;
use wf_application::commands::flow::history::LastLists;
use wf_application::commands::flow::meta::{self, Attributes, StateMeta};
use wf_application::commands::flow::pages::Pages;
use wf_application::commands::flow::record::{
    FlowMeta, NamedValue, Placed, Retained, RetainedKey, RetainedMap,
};
use wf_domain::workflow::FlowValue;
use wf_storage::cold::{ColdStore, Location};

use super::super::command::{Malformed, Reader, bin, optional_bin, optional_u64};
use super::Since;

/// Which kept value versions an image carries (perf note P2), with the
/// store to read those on disk from (ADR-016 phase D).
#[derive(Clone, Copy)]
pub(crate) enum Kept<'a> {
    /// Every one, read back when on disk: a cold file or a portable image
    /// holds the whole Flow.
    All(&'a ColdStore),
    /// Those in memory: a snapshot names those on disk in a section of its
    /// own.
    Resident,
    /// Those no logged after-image carries yet: replay adds them to the
    /// ones the Flow had, so a change logs only the versions it kept. With
    /// what the Flow was before the change, when that is known, it says what
    /// of the Flow the change left as it was (ADR-059).
    Unlogged(&'a ColdStore, Option<Since<'a>>),
}

impl<'a> Kept<'a> {
    /// The Flow's version and fields before the change, when the image is to
    /// say how those changed, and the lists the shard made last.
    pub(super) fn was(self) -> Option<(u64, &'a FlowMeta, &'a LastLists)> {
        let Self::Unlogged(_, Some(since)) = self else {
            return None;
        };
        since.meta.map(|meta| (since.version, meta, since.lists))
    }
}

/// The bytes of a kept version, read from its cold file when on disk;
/// `None` when that read fails.
pub(crate) fn kept_bytes<'a>(store: &ColdStore, kept: &'a Retained) -> Option<Cow<'a, [u8]>> {
    match kept {
        Retained::Bytes(bytes) => Some(Cow::Borrowed(bytes)),
        Retained::Stored(stored) => store
            .read(Location {
                file: stored.file,
                offset: stored.offset,
                length: stored.length,
            })
            .ok()
            .map(Cow::Owned),
    }
}

/// The bytes of a payload, result or error, read from its file when on
/// disk (ADR-029); `None` when that read fails.
pub(crate) fn value_bytes<'a>(store: &ColdStore, value: &'a FlowValue) -> Option<Cow<'a, [u8]>> {
    match value {
        FlowValue::Bytes(bytes) => Some(Cow::Borrowed(bytes)),
        FlowValue::OnDisk(place) => store
            .read(Location {
                file: place.file,
                offset: place.offset,
                length: place.length,
            })
            .ok()
            .map(Cow::Owned),
    }
}

/// Kept versions with their bytes, in memory or read back.
type Selected<'a> = Vec<(&'a RetainedKey, Cow<'a, [u8]>)>;

/// The versions `kept` selects with their bytes; `None` when one on disk
/// cannot be read.
fn selected<'a>(meta: &'a FlowMeta, kept: Kept<'_>) -> Option<Selected<'a>> {
    let mut versions = Vec::new();
    let mut add = |key: &'a RetainedKey, version: &'a Retained, store: Option<&ColdStore>| {
        match (version, store) {
            (Retained::Bytes(bytes), _) => versions.push((key, Cow::Borrowed(bytes.as_slice()))),
            (Retained::Stored(_), Some(store)) => versions.push((key, kept_bytes(store, version)?)),
            (Retained::Stored(_), None) => {}
        }
        Some(())
    };
    match kept {
        Kept::All(store) => {
            for (key, version) in &meta.retained {
                add(key, version, Some(store))?;
            }
        }
        Kept::Resident => {
            for (key, version) in &meta.retained {
                add(key, version, None)?;
            }
        }
        Kept::Unlogged(store, _) => {
            for key in &meta.retained_unlogged {
                if let Some((key, version)) = meta.retained.get_key_value(key) {
                    add(key, version, Some(store))?;
                }
            }
        }
    }
    Some(versions)
}

fn encode_maps(out: &mut Vec<u8>, meta: &FlowMeta) -> Option<()> {
    meta::encode_attributes_into(&meta.attributes, out)?;
    meta::encode_state_meta_into(&meta.state_meta, out)
}

fn encode_retained(out: &mut Vec<u8>, meta: &FlowMeta, kept: Kept<'_>) -> Option<()> {
    if meta.retained.is_empty() {
        out.extend_from_slice(&0_u32.to_be_bytes());
        return Some(());
    }
    let versions = selected(meta, kept)?;
    out.extend_from_slice(&u32::try_from(versions.len()).ok()?.to_be_bytes());
    for ((kind, name, version), version_bytes) in versions {
        out.push(*kind);
        bin(out, name)?;
        out.extend_from_slice(&version.to_be_bytes());
        bin(out, &version_bytes)?;
    }
    Some(())
}

/// Writes the fields: the `whole` of them, or with the maps that may hold
/// many entries empty, for a change that says how those differ (ADR-059).
pub(super) fn encode(
    out: &mut Vec<u8>,
    meta: &FlowMeta,
    kept: Kept<'_>,
    whole: bool,
) -> Option<()> {
    let none = FlowMeta::default();
    let maps = if whole { meta } else { &none };
    for lineage in [
        &meta.parent_flow_id,
        &meta.parent_partition_key,
        &meta.root_flow_id,
        &meta.correlation_id,
    ] {
        optional_bin(out, lineage.as_deref())?;
    }
    out.extend_from_slice(&meta.retention_ttl_ms.to_be_bytes());
    match meta.max_active_ms {
        None => out.push(0),
        Some(MaxActive::Ms(value)) => {
            out.push(1);
            out.extend_from_slice(&value.to_be_bytes());
        }
        Some(MaxActive::Infinity) => out.push(2),
    }
    out.extend_from_slice(&meta.history_hot_max_events.to_be_bytes());
    out.extend_from_slice(&meta.history_max_events.to_be_bytes());
    encode_maps(out, maps)?;
    out.extend_from_slice(&u32::try_from(maps.values.len()).ok()?.to_be_bytes());
    for (name, value) in &maps.values {
        bin(out, name)?;
        out.extend_from_slice(&value.version.to_be_bytes());
        bin(out, &value.bytes)?;
    }
    for version in [
        meta.payload_version,
        meta.result_version,
        meta.error_version,
    ] {
        out.extend_from_slice(&version.to_be_bytes());
    }
    optional_u64(out, meta.ttl_ms);
    optional_u64(out, meta.terminal_until);
    out.extend_from_slice(&u32::try_from(maps.signal_keys.len()).ok()?.to_be_bytes());
    for (key, digest) in &maps.signal_keys {
        bin(out, key)?;
        bin(out, digest)?;
    }
    out.push(6);
    out.extend_from_slice(&u32::try_from(maps.child_groups.len()).ok()?.to_be_bytes());
    for (id, group) in &maps.child_groups {
        bin(out, id)?;
        group.encode_term_into(out)?;
    }
    optional_bin(out, meta.rewound_to.as_deref())?;
    out.extend_from_slice(
        &u32::try_from(meta.indexed_attributes.len())
            .ok()?
            .to_be_bytes(),
    );
    for name in &meta.indexed_attributes {
        bin(out, name.as_bytes())?;
    }
    optional_bin(out, meta.indexed_state_meta.as_deref().map(str::as_bytes))?;
    let governance = match maps.governance.as_deref() {
        Some(governance) => Some(governance.encode()?),
        None => None,
    };
    optional_bin(out, governance.as_deref())?;
    // Attached references (audit gap G9): name and reference each.
    out.extend_from_slice(&u32::try_from(maps.value_refs.len()).ok()?.to_be_bytes());
    for (name, reference) in &maps.value_refs {
        bin(out, name)?;
        bin(out, reference)?;
    }
    // Kept value versions (ADR-016 phase C): kind, name, version, term
    // flag and bytes each.
    encode_retained(out, meta, kept)?;
    encode_tail(out, meta)
}

/// A stored value as the payload (audit gap G16), and how often the Flow was
/// released (ADR-048). A Flow that was not is written as before that count: 0
/// or 1, then the reference. 2 and 3 are the same with the count after them.
fn encode_tail(out: &mut Vec<u8>, meta: &FlowMeta) -> Option<()> {
    let counted = meta.releases > 0;
    let flag = u8::from(meta.payload_ref.is_some());
    out.push(if counted {
        flag.saturating_add(2)
    } else {
        flag
    });
    if let Some(reference) = &meta.payload_ref {
        bin(out, reference)?;
    }
    if counted {
        out.extend_from_slice(&meta.releases.to_be_bytes());
    }
    Some(())
}

/// What [`encode_tail`] wrote.
fn decode_tail(reader: &mut Reader<'_>) -> Result<(Option<Vec<u8>>, u64), Malformed> {
    let (referenced, counted) = match reader.u8()? {
        0 => (false, false),
        1 => (true, false),
        2 => (false, true),
        3 => (true, true),
        _ => return Err(Malformed),
    };
    let reference = if referenced {
        Some(reader.bin()?.to_vec())
    } else {
        None
    };
    Ok((reference, if counted { reader.u64()? } else { 0 }))
}

pub(super) fn read_term(reader: &mut Reader<'_>) -> Result<Term, Malformed> {
    let (value, rest) = Term::decode(reader.0).ok_or(Malformed)?;
    reader.0 = rest;
    Ok(value)
}

pub(super) fn text_map(value: Term) -> Result<Vec<(String, Term)>, Malformed> {
    let Term::Map(entries) = value else {
        return Err(Malformed);
    };
    entries
        .into_iter()
        .map(|(key, value)| Ok((String::from_utf8(key).map_err(|_| Malformed)?, value)))
        .collect()
}

pub(super) fn decode(reader: &mut Reader<'_>) -> Result<FlowMeta, Malformed> {
    let parent_flow_id = reader.optional_bin()?;
    let parent_partition_key = reader.optional_bin()?;
    let root_flow_id = reader.optional_bin()?;
    let correlation_id = reader.optional_bin()?;
    let retention_ttl_ms = reader.u64()?;
    let max_active_ms = match reader.u8()? {
        0 => None,
        1 => Some(MaxActive::Ms(reader.u64()?)),
        2 => Some(MaxActive::Infinity),
        _ => return Err(Malformed),
    };
    let history_hot_max_events = reader.u64()?;
    let history_max_events = reader.u64()?;
    let attributes: Attributes = text_map(read_term(reader)?)?.into_iter().collect();
    let mut state_meta = StateMeta::new();
    for (state, entries) in text_map(read_term(reader)?)? {
        state_meta.insert(state, text_map(entries)?.into_iter().collect());
    }
    let count = u32::from_be_bytes(reader.array()?);
    let mut values = Pages::new();
    for _ in 0..count {
        let name = reader.bin()?.to_vec();
        let version = reader.u64()?;
        let bytes = reader.bin()?.to_vec();
        values.insert(name, NamedValue::new(version, bytes));
    }
    let mut meta = FlowMeta {
        parent_flow_id,
        parent_partition_key,
        root_flow_id,
        correlation_id,
        retention_ttl_ms,
        max_active_ms,
        history_hot_max_events,
        history_max_events,
        attributes,
        state_meta,
        values,
        payload_version: reader.u64()?,
        result_version: reader.u64()?,
        error_version: reader.u64()?,
        ttl_ms: reader.optional_u64()?,
        terminal_until: reader.optional_u64()?,
        signal_keys: {
            let count = u32::from_be_bytes(reader.array()?);
            let mut keys = Pages::new();
            for _ in 0..count {
                let key = reader.bin()?.to_vec();
                keys.insert(key, reader.bin()?.to_vec());
            }
            keys
        },
        child_groups: match read_term(reader)? {
            Term::Map(entries) => entries
                .into_iter()
                .map(|(id, group)| Ok((id, ChildGroup::from_term(&group).ok_or(Malformed)?)))
                .collect::<Result<Pages<_, _>, Malformed>>()?,
            _ => return Err(Malformed),
        },
        rewound_to: reader.optional_bin()?,
        indexed_attributes: {
            let count = u32::from_be_bytes(reader.array()?);
            (0..count)
                .map(|_| String::from_utf8(reader.bin()?.to_vec()).map_err(|_| Malformed))
                .collect::<Result<Vec<_>, Malformed>>()?
        },
        indexed_state_meta: reader
            .optional_bin()?
            .map(|key| String::from_utf8(key).map_err(|_| Malformed))
            .transpose()?,
        governance: reader
            .optional_bin()?
            .map(|bytes| Governance::decode(&bytes).map(Box::new).ok_or(Malformed))
            .transpose()?,
        value_refs: {
            let count = u32::from_be_bytes(reader.array()?);
            let mut refs = Pages::new();
            for _ in 0..count {
                let name = reader.bin()?.to_vec();
                refs.insert(name, reader.bin()?.to_vec());
            }
            refs
        },
        retained: decode_retained(reader)?,
        retained_unlogged: Vec::new(),
        payload_ref: None,
        releases: 0,
        // The shard holds the files of the values the record has on disk.
        placed: Placed::default(),
    };
    (meta.payload_ref, meta.releases) = decode_tail(reader)?;
    Ok(meta)
}

/// Kept value versions (ADR-016 phase C).
fn decode_retained(reader: &mut Reader<'_>) -> Result<RetainedMap, Malformed> {
    let count = u32::from_be_bytes(reader.array()?);
    let mut retained = Pages::new();
    for _ in 0..count {
        let kind = reader.u8()?;
        let name = reader.bin()?.to_vec();
        let version = reader.u64()?;
        let bytes = reader.bin()?.to_vec();
        retained.insert((kind, name, version), Retained::Bytes(bytes));
    }
    Ok(retained)
}
