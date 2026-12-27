//! What a Flow takes in a record, counted from lengths and never too low
//! (ADR-055): the names, values, signal keys, effects and child groups its
//! image repeats, and what an event says of them again.

use wf_application::commands::flow::children::ChildGroup;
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

/// What finishing the children still running adds to `group`: a status and a
/// reference to a result each, which names the child and its partition.
pub(super) fn awaited(group: &ChildGroup) -> usize {
    let running = |status: &Vec<u8>| status.as_slice() == b"running";
    let children = group.children.iter().zip(group.child_partitions.values());
    sum(children
        .filter(|((_, status), _)| running(status))
        .map(|((id, _), partition)| {
            let named = id.len().saturating_mul(3);
            sum([named, partition.len(), 112])
        }))
}

pub(super) fn group(group: &ChildGroup) -> usize {
    let children = group.children.keys().map(|id| {
        // Its id, its status and its partition, by id again.
        id.len().saturating_mul(2).saturating_add(64)
    });
    let partitions = group.child_partitions.values().map(Vec::len);
    let results = group.results.iter().map(|(id, (_, result, error))| {
        let references = [result, error].map(|value| value.as_ref().map_or(0, Vec::len));
        sum([id.len(), 64, sum(references)])
    });
    sum(children.chain(partitions).chain(results))
        .saturating_add(EACH)
        .saturating_add(awaited(group))
}

fn governance(governance: &Governance) -> usize {
    let effects = governance.effects.iter().map(|(key, effect)| {
        let optional = [
            &effect.idempotency_key,
            &effect.external_id,
            &effect.error,
            &effect.reason,
        ];
        sum([
            EACH,
            key.len(),
            effect.effect_type.len(),
            effect.flow_type.len(),
            effect.state.len(),
            effect.operation_digest.len(),
            effect.policy_hash.len(),
            sum(optional.map(|field| field.as_ref().map_or(0, Vec::len))),
        ])
    });
    let ledger = governance.ledger.iter().map(|event| {
        let denial = event.denial.iter().flatten().map(Vec::len);
        sum([
            EACH,
            event.id.len(),
            event.effect_key.len(),
            event.effect_type.len(),
            event.policy_hash.len(),
            sum(denial),
        ])
    });
    sum(effects.chain(ledger))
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

/// What the JSON of the Flow's named values and references takes in each
/// event, where one byte can take six.
fn named_in_event(key: &Key, meta: &FlowMeta) -> usize {
    // The reference of a value names its Flow.
    let owner = sum([key.0.name().len(), key.1.len()]).saturating_mul(6);
    let values = meta
        .values
        .keys()
        .map(|name| sum([name.len().saturating_mul(8), owner, EACH]));
    let references = meta
        .value_refs
        .iter()
        .map(|(name, reference)| sum([name.len(), reference.len(), EACH]).saturating_mul(6));
    sum(values.chain(references))
}

fn fields(meta: &FlowMeta) -> usize {
    let named = meta
        .values
        .iter()
        .map(|(name, value)| sum([EACH, name.len(), value.bytes.len()]));
    let signals = meta
        .signal_keys
        .iter()
        .map(|(key, digest)| sum([EACH, key.len(), digest.len()]));
    let references = meta
        .value_refs
        .iter()
        .map(|(name, reference)| sum([EACH, name.len(), reference.len()]));
    sum(named.chain(signals).chain(references))
        .saturating_add(sum(meta.child_groups.values().map(group)))
        .saturating_add(meta.governance.as_deref().map_or(0, governance))
        .saturating_add(unlogged(meta))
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
/// events takes, and what the changes nobody asks for add to it.
pub(super) fn bound(key: &Key, (record, _, meta): Stored<'_>, events: usize) -> usize {
    let event = meta
        .map_or(0, |meta| named_in_event(key, meta))
        .saturating_add(EACH >> 1)
        .saturating_add(names(key, record, meta));
    sum([
        EACH,
        values(record),
        meta.map_or(0, fields),
        event.saturating_mul(events.max(1)),
    ])
}

/// At least what one more named value of `length` bytes adds to the record of
/// its Flow.
pub(in super::super) fn named(key: &Key, name: &[u8], length: usize) -> usize {
    let owner = sum([key.0.name().len(), key.1.len()]).saturating_mul(6);
    sum([2 * EACH, name.len().saturating_mul(9), owner, length])
}
