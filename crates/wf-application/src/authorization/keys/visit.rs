//! Zero-allocation key visitors mirroring [`super::flow`], [`super::claimed`],
//! [`super::created`], [`super::created_packed`], [`super::completed`],
//! [`super::completed_packed`], and [`super::mutated_packed`].

use crate::commands::flow::governance::{self, approval};
use crate::commands::flow::info::Scope;
use crate::commands::flow::{FlowCommand, Term, archive, fork, schedule};
use crate::commands::queue::{
    ClaimFlows, CompleteFlow, CreateFlows, PackedCompleteFlows, PackedCreateFlows,
    PackedMutationBatch,
};
use crate::routing::Partition;

use super::super::users::Refusal;
use super::{GLOBAL, partition, partition_or};

type Emit<'a> = &'a mut dyn FnMut(&[u8]) -> Result<(), Refusal>;

/// Each Flow by the partition it is routed to, whatever its batch names.
fn visit_each<'a>(
    flows: impl Iterator<Item = (&'a [u8], Option<&'a Vec<u8>>)>,
    emit: Emit<'_>,
) -> Result<(), Refusal> {
    for (id, own) in flows {
        emit(partition_or(own.map(Vec::as_slice), id))?;
    }
    Ok(())
}

/// Visits every key touched by `command` without allocating a `Vec`.
///
/// # Errors
/// Propagates the first [`Refusal`] returned by `emit`.
pub fn visit_flow(command: &FlowCommand, emit: Emit<'_>) -> Result<(), Refusal> {
    match command {
        FlowCommand::Create(create) => {
            emit(partition_or(create.partition_key.as_deref(), &create.id))
        }
        FlowCommand::CreateMany(batch) => visit_each(
            batch
                .items
                .iter()
                .map(|item| (item.id.as_slice(), item.partition_key.as_ref())),
            emit,
        ),
        FlowCommand::Get(get) => emit(partition_or(get.partition_key.as_deref(), GLOBAL)),
        FlowCommand::History(query) => emit(partition_or(query.partition_key.as_deref(), GLOBAL)),
        FlowCommand::Many(batch) => visit_each(
            batch
                .items
                .iter()
                .map(|item| (item.id.as_slice(), item.partition_key.as_ref())),
            emit,
        ),
        FlowCommand::ValuePut(put) => emit(partition_or(
            put.partition_key.as_deref(),
            put.named.as_ref().map_or(GLOBAL, |(owner, _)| owner),
        )),
        FlowCommand::RunSteps(steps) if !steps.items.is_empty() => visit_each(
            steps
                .items
                .iter()
                .map(|(id, partition)| (id.as_slice(), partition.as_ref())),
            emit,
        ),
        FlowCommand::SpawnChildren(spawn) => {
            emit(partition_or(Some(&spawn.partition_key), &spawn.parent_id))?;
            let children = spawn.children.iter();
            visit_each(
                children.map(|child| (child.id.as_slice(), child.partition_key.as_ref())),
                emit,
            )
        }
        FlowCommand::PolicySet(set) => emit(&set.flow_type),
        FlowCommand::PolicyGet(get) => emit(&get.flow_type),
        FlowCommand::Info(read) => emit(match &read.scope {
            Scope::Partition(Partition::Named(name)) => partition(name),
            Scope::Partition(Partition::Auto(_)) | Scope::Auto => GLOBAL,
        }),
        FlowCommand::Query(query) => emit(query.partition_key().map_or(GLOBAL, partition)),
        FlowCommand::Schedule(command) => visit_scheduled(command, emit),
        FlowCommand::Fork(command) => match command.as_ref() {
            fork::Command::Fork(fork) => {
                emit(partition_or(fork.partition_key.as_deref(), &fork.id))?;
                emit(&fork.group.partition)
            }
            fork::Command::Create(create) => emit(&create.group.partition),
            fork::Command::Get(group) | fork::Command::Cancel(fork::Cancel { group, .. }) => {
                emit(&group.partition)
            }
        },
        FlowCommand::Governance(command) => visit_governed(command, emit),
        FlowCommand::Workers(command) => {
            emit(partition(command.pool()))?;
            let named = command.partitions().iter();
            named.map(|name| partition(name)).try_for_each(emit)
        }
        // Its keys are checked where its values are (ADR-062).
        FlowCommand::ValueMget(read) if read.reader.is_some() => Ok(()),
        FlowCommand::ValueMget(_)
        | FlowCommand::RunSteps(_)
        | FlowCommand::RetentionCleanup(_)
        | FlowCommand::QueryIndexes(_)
        | FlowCommand::Archive(archive::Command::Status { .. }) => emit(GLOBAL),
        FlowCommand::Archive(archive::Command::Get(get)) => {
            emit(partition_or(get.partition_key.as_deref(), GLOBAL))
        }
        FlowCommand::Archive(archive::Command::List(list)) => {
            emit(partition_or(list.partition_key.as_deref(), GLOBAL))
        }
        FlowCommand::Archive(archive::Command::Restore(restore)) => {
            emit(partition_or(restore.partition_key.as_deref(), GLOBAL))
        }
        FlowCommand::Archive(archive::Command::Erase(erase)) => {
            emit(partition_or(erase.partition_key.as_deref(), GLOBAL))
        }
        FlowCommand::Mutate(_)
        | FlowCommand::StartAndClaim(_)
        | FlowCommand::Signal(_)
        | FlowCommand::Rewind(_)
        | FlowCommand::Effect(_) => emit(
            command
                .target()
                .map_or(GLOBAL, |(id, named)| partition_or(named, id)),
        ),
    }
}

fn visit_scheduled(command: &schedule::Command, emit: Emit<'_>) -> Result<(), Refusal> {
    let schedule::Command::Create(request) = command else {
        return emit(GLOBAL);
    };
    let id = Some(request.id.as_slice()).filter(|id| !id.is_empty());
    let field = |name: &[u8]| match request.options.get(b"target")?.get(name)? {
        Term::Bin(value) if !value.is_empty() => Some(value.as_slice()),
        _ => None,
    };
    let target = partition_or(field(b"partition_key"), field(b"id").unwrap_or(GLOBAL));
    let id = id.unwrap_or(GLOBAL);
    if target == GLOBAL && id != GLOBAL {
        emit(GLOBAL)?;
        emit(id)
    } else {
        emit(id)?;
        emit(target)
    }
}

fn visit_approval_keys(approval: &approval::Approval, emit: Emit<'_>) -> Result<(), Refusal> {
    let mut seen: [&[u8]; 3] = [&[], &[], &[]];
    let mut count = 0_usize;
    for key in [
        approval.id.as_slice(),
        approval.flow_id.as_slice(),
        approval.scope.as_slice(),
    ] {
        if key.is_empty() || seen.get(..count).is_some_and(|prior| prior.contains(&key)) {
            continue;
        }
        if let Some(slot) = seen.get_mut(count) {
            *slot = key;
            count = count.saturating_add(1);
        }
        emit(key)?;
    }
    Ok(())
}

fn visit_governed(command: &governance::Command, emit: Emit<'_>) -> Result<(), Refusal> {
    match command {
        governance::Command::Approval(approval::Command::Request(new)) => {
            visit_approval_keys(&new.approval, emit)
        }
        governance::Command::Circuit(_)
        | governance::Command::Budget(_)
        | governance::Command::Limit(_) => {
            emit(command.record().map_or(GLOBAL, |(_, scope)| scope))
        }
        governance::Command::Approval(_)
        | governance::Command::ApprovalList(_)
        | governance::Command::BudgetList(_)
        | governance::Command::LimitList(_)
        | governance::Command::Overview(_) => emit(GLOBAL),
    }
}

/// Visits every key touched by a claim request.
///
/// # Errors
/// Propagates the first [`Refusal`] returned by `emit`.
pub fn visit_claimed(request: &ClaimFlows, emit: Emit<'_>) -> Result<(), Refusal> {
    if let Some(limit) = &request.governance.scope {
        emit(limit)?;
    }
    match &request.partitions {
        Some(partitions) if !partitions.is_empty() => {
            for named in partitions {
                emit(partition(named.as_slice()))?;
            }
            Ok(())
        }
        _ => emit(GLOBAL),
    }
}

/// Visits every key touched by a queue create batch.
///
/// # Errors
/// Propagates the first [`Refusal`] returned by `emit`.
pub fn visit_created(request: &CreateFlows, emit: Emit<'_>) -> Result<(), Refusal> {
    visit_each(
        request
            .flows
            .iter()
            .map(|flow| (flow.id.as_slice(), flow.partition.as_ref())),
        emit,
    )
}

/// Visits every key touched by a packed queue create batch.
///
/// # Errors
/// Propagates the first [`Refusal`] returned by `emit`.
pub fn visit_created_packed(request: &PackedCreateFlows, emit: Emit<'_>) -> Result<(), Refusal> {
    for item in &request.items {
        emit(partition_or(
            request.item_partition(item),
            request.item_id(item),
        ))?;
    }
    Ok(())
}

/// Visits every key touched by queue completions.
///
/// # Errors
/// Propagates the first [`Refusal`] returned by `emit`.
pub fn visit_completed(completions: &[CompleteFlow], emit: Emit<'_>) -> Result<(), Refusal> {
    visit_each(
        completions
            .iter()
            .map(|flow| (flow.id.as_slice(), flow.partition.as_ref())),
        emit,
    )
}

/// Visits every key touched by packed queue completions.
///
/// # Errors
/// Propagates the first [`Refusal`] returned by `emit`.
pub fn visit_completed_packed(
    completions: &PackedCompleteFlows,
    emit: Emit<'_>,
) -> Result<(), Refusal> {
    for item in &completions.items {
        emit(partition_or(
            completions.item_partition(item),
            completions.item_id(item),
        ))?;
    }
    Ok(())
}

/// Visits every key touched by a packed lifecycle mutation batch.
///
/// # Errors
/// Propagates the first [`Refusal`] returned by `emit`.
pub fn visit_mutated_packed(batch: &PackedMutationBatch, emit: Emit<'_>) -> Result<(), Refusal> {
    for item in &batch.items {
        emit(partition_or(
            batch.item_partition(item),
            batch.item_id(item),
        ))?;
    }
    Ok(())
}
