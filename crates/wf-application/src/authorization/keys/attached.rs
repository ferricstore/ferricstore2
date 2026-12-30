//! The values a command attaches to a Flow by their references, which the
//! Flow's readers then read with it. A reference is no secret: it is made of
//! a hash of the partition, a Flow's id and a version. So one may attach
//! what one may read, and the shard that holds the values asks the caller's
//! rights about them ([`Reader`], ADR-062).

use crate::commands::flow::value::{ValueRef, parse_ref};
use crate::commands::flow::{FlowCommand, Term, schedule};
use crate::routing::Partition;

use super::super::KeyEmit;
use super::super::reader::Reader;
use super::super::users::Refusal;
use super::GLOBAL;

/// Gives each part of `command` that attaches a value the rights of its
/// caller, which `reader` tells.
pub(in super::super) fn lend(command: &mut FlowCommand, reader: impl Fn() -> Option<Reader>) {
    match command {
        FlowCommand::Create(new) if new.attached().next().is_some() => new.reader = reader(),
        FlowCommand::StartAndClaim(start) if start.create.attached().next().is_some() => {
            start.create.reader = reader();
        }
        FlowCommand::CreateMany(batch) => {
            for new in &mut batch.items {
                if new.attached().next().is_some() {
                    new.reader = reader();
                }
            }
        }
        // The parent's rights are asked for all its children at once.
        FlowCommand::SpawnChildren(spawn) => {
            let attaches = spawn
                .children
                .iter()
                .any(|new| new.attached().next().is_some());
            if attaches {
                spawn.reader = reader();
            }
        }
        FlowCommand::Mutate(change) if change.attached().next().is_some() => {
            change.reader = reader();
        }
        FlowCommand::Many(batch) => {
            for change in &mut batch.items {
                if change.attached().next().is_some() {
                    change.reader = reader();
                }
            }
        }
        FlowCommand::Signal(signal) if signal.attached().next().is_some() => {
            signal.reader = reader();
        }
        _ => {}
    }
}

/// Whether `command` attaches a value about which no shard will ask: its
/// caller is not limited, or the transport forgot to say so.
pub(in super::super) fn unasked(command: &FlowCommand) -> bool {
    match command {
        FlowCommand::Create(new) => new.reader.is_none() && new.attached().next().is_some(),
        FlowCommand::StartAndClaim(start) => {
            start.create.reader.is_none() && start.create.attached().next().is_some()
        }
        FlowCommand::CreateMany(batch) => batch
            .items
            .iter()
            .any(|new| new.reader.is_none() && new.attached().next().is_some()),
        FlowCommand::SpawnChildren(spawn) => {
            let mut children = spawn.children.iter();
            spawn.reader.is_none() && children.any(|new| new.attached().next().is_some())
        }
        FlowCommand::Mutate(change) => {
            change.reader.is_none() && change.attached().next().is_some()
        }
        FlowCommand::Many(batch) => batch
            .items
            .iter()
            .any(|change| change.reader.is_none() && change.attached().next().is_some()),
        FlowCommand::Signal(signal) => {
            signal.reader.is_none() && signal.attached().next().is_some()
        }
        _ => false,
    }
}

/// Visits the key of `reference`, which the Flows of a schedule in
/// `partition` attach. A value of that partition adds none: whoever reads
/// such a Flow reads there.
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
            ValueRef::Shared => emit(GLOBAL),
        };
    }
    let own = partition.is_some_and(|partition| partition.tag().as_bytes() == parsed.tag);
    if own { Ok(()) } else { emit(GLOBAL) }
}

/// Visits what the Flows of a new schedule will attach: they are made when
/// it is due, by nobody whose rights could be asked then.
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

/// Visits the key of each value `command` attaches that no shard asks
/// about; the caller must be allowed to read it.
///
/// # Errors
/// The first refusal of `emit`.
pub fn visit_attached(command: &FlowCommand, emit: KeyEmit<'_>) -> Result<(), Refusal> {
    match command {
        FlowCommand::Schedule(command) => of_schedule(command, emit),
        command if unasked(command) => emit(GLOBAL),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests;
