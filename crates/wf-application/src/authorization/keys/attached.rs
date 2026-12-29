//! The values a command attaches to a Flow by their references, which the
//! Flow's readers then read with it. A reference is no secret: it is made of
//! a hash of the partition, a Flow's id and a version. So who may attach one
//! must be allowed the key it lies under.

use std::collections::BTreeMap;

use crate::commands::flow::create::CreateFlow;
use crate::commands::flow::value::{ValueRef, parse_ref};
use crate::commands::flow::{FlowCommand, Term, schedule};
use crate::routing::Partition;

use super::super::KeyEmit;
use super::super::users::Refusal;

/// The key of a value whose partition its reference does not tell, or that
/// was kept under none: only a pattern of every key takes it.
const ANY_OTHER: &[u8] = b"* of another partition";

/// Visits the key of `reference`, which a Flow of `partition` attaches. The
/// Flow's own partition is among the command's keys already.
fn visit(
    partition: Option<&Partition>,
    reference: &[u8],
    emit: KeyEmit<'_>,
) -> Result<(), Refusal> {
    // One that is no reference names nothing.
    let Some(parsed) = parse_ref(reference) else {
        return Ok(());
    };
    if parsed.tag.starts_with(b"fa:") {
        return match &parsed.target {
            ValueRef::Flow { id: owner, .. } | ValueRef::Named { owner, .. } => emit(owner),
            ValueRef::Shared => emit(ANY_OTHER),
        };
    }
    let own = partition.is_some_and(|partition| partition.tag().as_bytes() == parsed.tag);
    if own { Ok(()) } else { emit(ANY_OTHER) }
}

/// Visits what the Flow `id` attaches.
fn of_flow(
    (id, partition): (&[u8], Option<&[u8]>),
    payload: Option<&Vec<u8>>,
    named: &BTreeMap<Vec<u8>, Vec<u8>>,
    emit: KeyEmit<'_>,
) -> Result<(), Refusal> {
    if payload.is_none() && named.is_empty() {
        return Ok(());
    }
    let partition = Partition::for_new_flow(id, partition);
    let mut references = payload.into_iter().chain(named.values());
    references.try_for_each(|reference| visit(Some(&partition), reference, emit))
}

/// Visits what the Flows of a new schedule will attach.
fn of_schedule(request: &schedule::Command, emit: KeyEmit<'_>) -> Result<(), Refusal> {
    let schedule::Command::Create(request) = request else {
        return Ok(());
    };
    let field = |name: &[u8]| request.options.get(b"target")?.get(name);
    let partition = match field(b"partition_key") {
        Some(Term::Bin(name)) if !name.is_empty() => Some(Partition::parse(name)),
        _ => None,
    };
    let mut attach = |term: &Term| match term {
        Term::Bin(reference) => visit(partition.as_ref(), reference, emit),
        _ => Ok(()),
    };
    field(b"payload_ref").map_or(Ok(()), &mut attach)?;
    match field(b"value_refs") {
        Some(Term::Map(named)) => named.iter().try_for_each(|(_, term)| attach(term)),
        _ => Ok(()),
    }
}

/// Visits the key of each value `command` attaches to a Flow.
///
/// # Errors
/// The first refusal of `emit`.
pub fn visit_attached(command: &FlowCommand, emit: KeyEmit<'_>) -> Result<(), Refusal> {
    let mut create = |batch: Option<&Vec<u8>>, new: &CreateFlow| {
        let own = new.partition_key.as_ref().or(batch);
        let flow = (new.id.as_slice(), own.map(Vec::as_slice));
        of_flow(flow, new.payload_ref.as_ref(), &new.value_refs, emit)
    };
    match command {
        FlowCommand::Create(new) => create(None, new),
        FlowCommand::StartAndClaim(start) => create(None, &start.create),
        FlowCommand::CreateMany(many) => {
            let batch = many.partition_key.as_ref();
            many.items.iter().try_for_each(|new| create(batch, new))
        }
        FlowCommand::SpawnChildren(spawn) => {
            spawn.children.iter().try_for_each(|new| create(None, new))
        }
        FlowCommand::Mutate(change) => {
            let flow = (change.id.as_slice(), change.partition_key.as_deref());
            of_flow(flow, change.payload_ref.as_ref(), &change.value_refs, emit)
        }
        FlowCommand::Many(batch) => batch.items.iter().try_for_each(|change| {
            let own = change
                .partition_key
                .as_ref()
                .or(batch.partition_key.as_ref());
            let flow = (change.id.as_slice(), own.map(Vec::as_slice));
            of_flow(flow, change.payload_ref.as_ref(), &change.value_refs, emit)
        }),
        FlowCommand::Signal(signal) => {
            let flow = (signal.id.as_slice(), signal.partition_key.as_deref());
            of_flow(flow, None, &signal.value_refs, emit)
        }
        FlowCommand::Schedule(command) => of_schedule(command, emit),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests;
