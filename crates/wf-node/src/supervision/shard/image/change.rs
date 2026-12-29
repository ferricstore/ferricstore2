//! What a logged change says of a Flow's fields beyond its record (ADR-059):
//! those with few bytes as they are now, and of the maps that may hold many
//! only the entries that are others than before.
//!
//! Layout: the Flow's version before the change and a [`mark`] of what its
//! maps held then, its fields as [`super::meta`] writes them but with those
//! maps empty, then of each map how it changed: the attributes whole when any
//! did, the state metadata by state, the named values, the signal keys and the
//! attached references by name, the child groups by id and the effects with
//! the ledger ([`governance`]). An entry is its key, then `0` when it is gone
//! or `1` and its value.
//!
//! What is written is worked out from the Flow before and after, not told by
//! the command that changed it. A member reads it against the Flow it has: one
//! that is not as the change left from is refused, never changed.

mod governance;

use std::borrow::Cow;
use std::collections::BTreeMap;

use wf_application::commands::flow::Term;
use wf_application::commands::flow::children::ChildGroup;
use wf_application::commands::flow::history::LastLists;
use wf_application::commands::flow::meta;
use wf_application::commands::flow::pages::{Pages, Weigh};
use wf_application::commands::flow::record::{FlowMeta, NamedValue};
use wf_domain::workflow::{FlowValue, ValueSlot, WorkflowRecord};

use super::super::command::{Malformed, Reader, bin, optional_bin};
use super::Kept;
use super::meta::{decode as decode_fields, encode as encode_fields, read_term, text_map};

/// What a Flow was before the change its image logs.
#[derive(Clone, Copy)]
pub(crate) struct Since<'a> {
    pub(crate) version: u64,
    /// Its record then; `None` when the change left its payload, result and
    /// error as they were.
    pub(crate) record: Option<&'a WorkflowRecord>,
    /// Its fields then, when the image is to say how they changed.
    pub(crate) meta: Option<&'a FlowMeta>,
    /// The lists the shard made last.
    pub(crate) lists: &'a LastLists,
}

impl Since<'_> {
    /// Whether the Flow had `value` in `slot` already.
    pub(super) fn had(&self, slot: ValueSlot, value: &FlowValue) -> bool {
        self.record
            .is_none_or(|record| record.value(slot) == Some(value))
    }
}

/// About what the maps of `meta` take in a record, counted from what they
/// know of themselves.
pub(crate) fn maps_weigh(meta: &FlowMeta) -> usize {
    fn map<K, V>(map: &Pages<K, V>) -> usize {
        let (keys, values) = map.weight();
        let each = map.len().saturating_mul(12);
        keys.saturating_add(values).saturating_add(each)
    }
    let states = meta.state_meta.values().map(BTreeMap::len);
    let labels = states.fold(meta.attributes.len(), usize::saturating_add);
    let governance = meta.governance.as_deref().map_or(0, |governance| {
        map(&governance.effects)
            .saturating_add(governance.effects.len().saturating_mul(200))
            .saturating_add(governance.ledger.encoded_bytes())
    });
    [
        labels.saturating_mul(24),
        map(&meta.values),
        map(&meta.signal_keys),
        map(&meta.value_refs),
        map(&meta.child_groups),
        governance,
    ]
    .into_iter()
    .fold(0, usize::saturating_add)
}

/// Eight bytes that tell a Flow's maps from those with more, fewer or longer
/// entries, without going through them. It is part of the format.
fn mark(meta: &FlowMeta) -> u64 {
    fn map<K, V: Weigh>(map: &Pages<K, V>) -> [usize; 3] {
        let (keys, values) = map.weight();
        [map.len(), keys, values]
    }
    let governance = meta.governance.as_deref();
    let children = meta.child_groups.values().map(|group| {
        let (children, results) = (group.children.len(), group.results.len());
        [children, results, group.child_partitions.len()]
    });
    let counted = [
        [meta.attributes.len(), meta.state_meta.len(), 0],
        map(&meta.values),
        map(&meta.signal_keys),
        map(&meta.value_refs),
        [
            governance.map_or(0, |held| held.effects.len()),
            governance.map_or(0, |held| held.effects.weight().0),
            governance.map_or(0, |held| held.ledger.len()),
        ],
    ];
    // FNV-1a over the numbers.
    let numbers = counted.into_iter().chain(children).flatten();
    numbers.fold(0xCBF2_9CE4_8422_2325, |mark, number| {
        let number = u64::try_from(number).unwrap_or(u64::MAX);
        (mark ^ number).wrapping_mul(0x0100_0000_01B3)
    })
}

fn count(out: &mut Vec<u8>, items: usize) -> Option<()> {
    out.extend_from_slice(&u32::try_from(items).ok()?.to_be_bytes());
    Some(())
}

/// A map now, and as it was.
type Both<'a, V> = (&'a Pages<Vec<u8>, V>, &'a Pages<Vec<u8>, V>);

/// Writes the entries of `map` that are others than in `was`; `value` writes
/// what one has now, from what it had.
fn encode_map<V: PartialEq>(
    out: &mut Vec<u8>,
    (map, was): Both<'_, V>,
    mut value: impl FnMut(&mut Vec<u8>, &V, Option<&V>) -> Option<()>,
) -> Option<()> {
    let changes = map.changes(was);
    count(out, changes.len())?;
    for (key, now) in changes {
        bin(out, key)?;
        match now {
            None => out.push(0),
            Some(now) => value(out, now, was.get(key))?,
        }
    }
    Some(())
}

/// Reads what [`encode_map`] wrote into `map`, which is as it was; `value`
/// reads what an entry has now, by its mark and what it had.
fn decode_map<'a, V: Clone + Weigh>(
    reader: &mut Reader<'a>,
    map: &mut Pages<Vec<u8>, V>,
    mut value: impl FnMut(&mut Reader<'a>, u8, Option<&V>) -> Result<V, Malformed>,
) -> Result<(), Malformed> {
    let count = u32::from_be_bytes(reader.array()?);
    for _ in 0..count {
        let key = reader.bin()?;
        match reader.u8()? {
            0 => drop(map.remove(key).ok_or(Malformed)?),
            mark => {
                let now = value(reader, mark, map.get(key))?;
                map.insert(key.to_vec(), now);
            }
        }
    }
    Ok(())
}

fn decode_text(
    reader: &mut Reader<'_>,
    mark: u8,
    _: Option<&Vec<u8>>,
) -> Result<Vec<u8>, Malformed> {
    (mark == 1).then_some(()).ok_or(Malformed)?;
    Ok(reader.bin()?.to_vec())
}

fn encode_value(out: &mut Vec<u8>, value: &NamedValue, _: Option<&NamedValue>) -> Option<()> {
    out.push(1);
    out.extend_from_slice(&value.version.to_be_bytes());
    bin(out, &value.bytes)
}

fn decode_value(
    reader: &mut Reader<'_>,
    mark: u8,
    _: Option<&NamedValue>,
) -> Result<NamedValue, Malformed> {
    (mark == 1).then_some(()).ok_or(Malformed)?;
    let version = reader.u64()?;
    Ok(NamedValue::new(version, reader.bin()?.to_vec()))
}

/// The mark of a group in which children ended and nothing else changed.
const ENDED: u8 = 2;

/// A group: whole, or the children that ended in it.
fn encode_group(out: &mut Vec<u8>, group: &ChildGroup, was: Option<&ChildGroup>) -> Option<()> {
    let Some(ended) = was.and_then(|was| group.ended_since(was)) else {
        out.push(1);
        return group.encode_term_into(out);
    };
    out.push(ENDED);
    optional_bin(out, group.resolved.as_deref())?;
    count(out, ended.len())?;
    for (id, (status, result, error)) in ended {
        bin(out, id)?;
        bin(out, status)?;
        optional_bin(out, result.as_deref())?;
        optional_bin(out, error.as_deref())?;
    }
    Some(())
}

fn decode_group(
    reader: &mut Reader<'_>,
    mark: u8,
    was: Option<&ChildGroup>,
) -> Result<ChildGroup, Malformed> {
    if mark == 1 {
        return ChildGroup::from_term(&read_term(reader)?).ok_or(Malformed);
    }
    let mut group = was.filter(|_| mark == ENDED).ok_or(Malformed)?.clone();
    group.resolved = reader.optional_bin()?;
    let count = u32::from_be_bytes(reader.array()?);
    for _ in 0..count {
        let id = reader.bin()?;
        if !group.children.contains_key(id) {
            return Err(Malformed);
        }
        let status = reader.bin()?.to_vec();
        group.record_end(id, (status, reader.optional_bin()?, reader.optional_bin()?));
    }
    Ok(group)
}

/// The attributes when they are others, and the states whose metadata is.
fn encode_labels(out: &mut Vec<u8>, meta: &FlowMeta, was: &FlowMeta) -> Option<()> {
    let same = meta.attributes == was.attributes;
    out.push(u8::from(!same));
    if !same {
        meta::encode_attributes_into(&meta.attributes, out)?;
    }
    let gone = was.state_meta.keys();
    let gone: Vec<_> = gone
        .filter(|state| !meta.state_meta.contains_key(*state))
        .collect();
    let set: Vec<_> = meta
        .state_meta
        .iter()
        .filter(|(state, entries)| was.state_meta.get(*state) != Some(*entries))
        .collect();
    count(out, gone.len().saturating_add(set.len()))?;
    for state in gone {
        bin(out, state.as_bytes())?;
        out.push(0);
    }
    for (state, entries) in set {
        bin(out, state.as_bytes())?;
        out.push(1);
        meta::encode_attributes_into(entries, out)?;
    }
    Some(())
}

fn decode_labels(
    reader: &mut Reader<'_>,
    meta: &mut FlowMeta,
    was: &FlowMeta,
) -> Result<(), Malformed> {
    let entries =
        |term: Term| -> Result<_, Malformed> { Ok(text_map(term)?.into_iter().collect()) };
    meta.attributes = match reader.u8()? {
        0 => was.attributes.clone(),
        1 => entries(read_term(reader)?)?,
        _ => return Err(Malformed),
    };
    meta.state_meta.clone_from(&was.state_meta);
    let count = u32::from_be_bytes(reader.array()?);
    for _ in 0..count {
        let state = std::str::from_utf8(reader.bin()?).map_err(|_| Malformed)?;
        match reader.u8()? {
            0 => drop(meta.state_meta.remove(state).ok_or(Malformed)?),
            1 => {
                let entries = entries(read_term(reader)?)?;
                meta.state_meta.insert(state.to_owned(), entries);
            }
            _ => return Err(Malformed),
        }
    }
    Ok(())
}

/// Writes how the fields `meta` differ from `was`, those of the Flow when it
/// was at `version`.
pub(super) fn encode(
    out: &mut Vec<u8>,
    meta: &FlowMeta,
    (version, was): (u64, &FlowMeta),
    kept: Kept<'_>,
) -> Option<()> {
    out.extend_from_slice(&version.to_be_bytes());
    out.extend_from_slice(&mark(was).to_be_bytes());
    encode_fields(out, meta, kept, false)?;
    encode_labels(out, meta, was)?;
    encode_map(out, (&meta.values, &was.values), encode_value)?;
    let text = |out: &mut Vec<u8>, text: &Vec<u8>, _: Option<&_>| optional_bin(out, Some(text));
    encode_map(out, (&meta.signal_keys, &was.signal_keys), text)?;
    encode_map(out, (&meta.value_refs, &was.value_refs), text)?;
    encode_map(out, (&meta.child_groups, &was.child_groups), encode_group)?;
    let governance = [meta, was].map(|fields| fields.governance.as_deref());
    governance::encode(out, governance)
}

/// Reads what [`encode`] wrote, against the Flow this member has: its version
/// and its fields.
pub(super) fn decode(
    reader: &mut Reader<'_>,
    (version, was): (u64, Cow<'_, FlowMeta>),
) -> Result<FlowMeta, Malformed> {
    let was = &*was;
    if (reader.u64()?, reader.u64()?) != (version, mark(was)) {
        return Err(Malformed);
    }
    let mut meta = decode_fields(reader)?;
    decode_labels(reader, &mut meta, was)?;
    meta.values = was.values.clone();
    decode_map(reader, &mut meta.values, decode_value)?;
    meta.signal_keys = was.signal_keys.clone();
    decode_map(reader, &mut meta.signal_keys, decode_text)?;
    meta.value_refs = was.value_refs.clone();
    decode_map(reader, &mut meta.value_refs, decode_text)?;
    meta.child_groups = was.child_groups.clone();
    decode_map(reader, &mut meta.child_groups, decode_group)?;
    meta.governance = governance::decode(reader, was.governance.as_deref())?.map(Box::new);
    Ok(meta)
}
