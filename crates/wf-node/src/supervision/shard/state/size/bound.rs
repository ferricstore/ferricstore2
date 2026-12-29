//! What a Flow takes in a record, counted from lengths and never too low
//! (ADR-055): the names, values, signal keys, effects and child groups its
//! image repeats, and what an event says of them again.

use wf_application::commands::flow::effect::Governance;
use wf_application::commands::flow::record::{FlowMeta, Retained};
use wf_domain::workflow::{FlowValue, ValueSlot, WorkflowRecord};

use super::super::Key;
use super::super::children::terminal;
use super::Stored;

/// At least what a Flow's attributes and state metadata take, in a record and
/// again as an event's JSON: they have small limits of their own.
const LABELS: usize = 256 * 1024;
/// At least what the format adds to one item: lengths, versions, a digest and
/// the names of its fields.
pub(super) const EACH: usize = 512;
/// What it adds to a named value: two lengths and a version.
const VALUE: usize = 16;
/// What it adds to a pair of texts, a signal's key or a reference: two
/// lengths.
const PAIR: usize = 8;

pub(super) fn sum(parts: impl IntoIterator<Item = usize>) -> usize {
    parts.into_iter().fold(0, usize::saturating_add)
}

/// The bytes of the record's payload, result and error, on disk or not.
pub(super) fn values(record: &WorkflowRecord) -> usize {
    sum(ValueSlot::ALL.map(|slot| record.value(slot).map_or(0, FlowValue::len)))
}

/// The bytes of those on disk, which a logged image names in one byte. The
/// limit counts them, so that it does not depend on when they went there; not
/// those of a finished Flow without children, which is logged no more.
pub(super) fn values_on_disk(record: &WorkflowRecord, meta: Option<&FlowMeta>) -> usize {
    if terminal(record.state()) && meta.is_none_or(|meta| meta.child_groups.is_empty()) {
        return 0;
    }
    sum(ValueSlot::ALL.map(|slot| {
        record
            .value(slot)
            .filter(|value| value.on_disk().is_some())
            .map_or(0, FlowValue::len)
    }))
}

/// What `count` items take that the format adds `each` to, when their names
/// and values take these.
fn items(count: usize, each: usize, (names, values): (usize, usize)) -> usize {
    sum([count.saturating_mul(each), names, values])
}

/// The effects by what they hold, the ledger by what it takes.
fn governance(governance: &Governance) -> usize {
    let effects = &governance.effects;
    items(effects.len(), EACH, effects.weight()).saturating_add(governance.ledger.encoded_bytes())
}

fn unlogged(meta: &FlowMeta) -> usize {
    sum(meta.retained_unlogged.iter().map(|key| {
        let length = match meta.retained.get(key) {
            Some(Retained::Bytes(bytes)) => bytes.len(),
            Some(Retained::Stored(stored)) => usize::try_from(stored.length).unwrap_or(usize::MAX),
            None => 0,
        };
        sum([EACH, key.1.len(), length])
    }))
}

/// What the JSON of the Flow's named values and references takes in an event
/// at most, where one byte can take six: for when it is not made yet.
pub(super) fn named_in_event(key: &Key, meta: &FlowMeta) -> usize {
    // The reference of a value names its Flow.
    let owner = sum([key.0.name().len(), key.1.len()]).saturating_mul(6);
    let (names, _) = meta.values.weight();
    let count = meta.values.len();
    let values = sum([
        names.saturating_mul(8),
        count.saturating_mul(owner.saturating_add(EACH)),
    ]);
    let references = items(meta.value_refs.len(), EACH, meta.value_refs.weight());
    values.saturating_add(references.saturating_mul(6))
}

/// The maps know how many bytes they hold, so nothing is gone through.
fn fields(meta: &FlowMeta) -> usize {
    let (groups, children) = meta.child_groups.weight();
    sum([
        items(meta.values.len(), VALUE, meta.values.weight()),
        items(meta.signal_keys.len(), PAIR, meta.signal_keys.weight()),
        items(meta.value_refs.len(), PAIR, meta.value_refs.weight()),
        groups,
        children,
        meta.governance.as_deref().map_or(0, governance),
        unlogged(meta),
    ])
}

/// What a Flow's names take: where it is, what it is and who has it, as often
/// as a record and its event repeat them.
fn names(key: &Key, record: &WorkflowRecord, meta: Option<&FlowMeta>) -> usize {
    let lease = record.lease().map_or(0, |lease| {
        let token = lease.token.as_bytes().len();
        lease.worker.len().saturating_mul(2).saturating_add(token)
    });
    let lineage =
        meta.map_or(0, |meta| {
            let optional = [
                &meta.parent_flow_id,
                &meta.parent_partition_key,
                &meta.root_flow_id,
                &meta.correlation_id,
                &meta.payload_ref,
                &meta.rewound_to,
                &meta.rewound_to,
            ];
            let labels = !(meta.attributes.is_empty()
                && meta.state_meta.is_empty()
                && meta.indexed_attributes.is_empty());
            sum(optional.map(|field| field.as_ref().map_or(0, Vec::len)))
                .saturating_add(if labels { LABELS } else { 0 })
        });
    sum([
        key.0.name().len(),
        key.1.len(),
        record.workflow_type().len(),
        record.state().len().saturating_mul(2),
        record.run_state().map_or(0, <[u8]>::len),
        lease,
        lineage,
    ])
}

/// No less than what the record of a change to `flow` that appends `events`
/// events takes, and what the changes nobody asks for add to it. The lists of
/// the Flow's values take no more than `named` in all the events together.
pub(super) fn bound(
    key: &Key,
    (record, _, meta): Stored<'_>,
    (events, named): (usize, usize),
) -> usize {
    let event = (EACH >> 1).saturating_add(names(key, record, meta));
    sum([
        EACH,
        values(record),
        meta.map_or(0, fields),
        event.saturating_mul(events.max(1)),
        named,
    ])
}

/// At least what one more named value of `length` bytes adds to the record of
/// its Flow.
pub(in super::super) fn named(key: &Key, name: &[u8], length: usize) -> usize {
    let owner = sum([key.0.name().len(), key.1.len()]).saturating_mul(6);
    sum([2 * EACH, name.len().saturating_mul(9), owner, length])
}
