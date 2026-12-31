//! The keys a command touches, as Elixir's ACL checks them (ADR-030 step
//! 3): a Flow's partition, or its id when it has none; a partition named
//! `GLOBAL`, a command over every partition and one that names none touch
//! `*`, which only a pattern of every key covers (ADR-062): it is no name.
//! A batch touches each of its Flows' partitions, as each Flow lands, where
//! Elixir checks a batch partition alone when one is given.

use crate::commands::flow::governance::{self, approval};
use crate::commands::flow::info::Scope;
use crate::commands::flow::{FlowCommand, Term};
use crate::commands::flow::{archive, fork, schedule};
use crate::commands::queue::{
    ClaimFlows, CompleteFlow, CreateFlows, PackedCompleteFlows, PackedCreateFlows,
    PackedMutationBatch,
};
use crate::routing::Partition;

mod attached;
mod visit;

pub use attached::visit_attached;
pub(super) use attached::{lend, unasked};
pub use visit::{
    visit_claimed, visit_completed, visit_completed_packed, visit_created, visit_created_packed,
    visit_flow, visit_mutated_packed,
};

/// The key a command over every partition touches.
pub const GLOBAL: &[u8] = b"*";

/// A command that reads its keys and does nothing else.
pub(super) const READS: &str = "FLOW.VALUE.MGET";

/// What a command does with its keys, as Elixir's `KeyDiscovery` lists
/// Flow commands; a command it does not list reads and writes, and so does
/// `FLOW.FORK`, which it lists as a write: a fork's payload and values are
/// those of the Flow it is of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    /// Reads its keys.
    Read,
    /// Writes its keys.
    Write,
    /// Both.
    ReadWrite,
}

/// What `command` (upper case) does with its keys.
#[must_use]
pub fn access(command: &str) -> Access {
    match command {
        "FLOW.GET"
        | "FLOW.POLICY.GET"
        | "FLOW.QUERY"
        | "FLOW.INFO"
        | "FLOW.STATS"
        | "FLOW.ATTRIBUTES"
        | "FLOW.ATTRIBUTE_VALUES"
        | "FLOW.EFFECT.GET"
        | "FLOW.GOVERNANCE.LEDGER"
        | "FLOW.GOVERNANCE.OVERVIEW"
        | "FLOW.APPROVAL.GET"
        | "FLOW.APPROVAL.LIST"
        | "FLOW.CIRCUIT.GET"
        | "FLOW.BUDGET.GET"
        | "FLOW.BUDGET.LIST"
        | "FLOW.LIMIT.GET"
        | "FLOW.LIMIT.LIST"
        | "FLOW.HISTORY"
        | "FLOW.SCHEDULE.GET"
        | "FLOW.SCHEDULE.LIST"
        | "FLOW.VALUE.MGET"
        | "FLOW.FORK.GET"
        | "FLOW.WORKERS"
        | "FLOW.ARCHIVE.STATUS"
        | "FLOW.ARCHIVE.GET"
        | "FLOW.ARCHIVE.LIST" => Access::Read,
        "FLOW.CREATE"
        | "FLOW.CREATE_MANY"
        | "FLOW.WORKER_HEARTBEAT"
        | "FLOW.WORKER_LEAVE"
        | "FLOW.VALUE.PUT"
        | "FLOW.SIGNAL"
        | "FLOW.SPAWN_CHILDREN"
        | "FLOW.POLICY.SET"
        | "FLOW.CLAIM_DUE"
        | "FLOW.PUSH.SUBSCRIBE"
        | "FLOW.PUSH.CREDIT"
        | "FLOW.PUSH.UNSUBSCRIBE"
        | "FLOW.RECLAIM"
        | "FLOW.EXTEND_LEASE"
        | "FLOW.COMPLETE"
        | "FLOW.COMPLETE_AND_CLAIM"
        | "FLOW.COMPLETE_MANY"
        | "FLOW.TRANSITION"
        | "FLOW.STEP_CONTINUE"
        | "FLOW.START_AND_CLAIM"
        | "FLOW.RUN_STEPS_MANY"
        | "FLOW.TRANSITION_MANY"
        | "FLOW.RETRY"
        | "FLOW.RETRY_MANY"
        | "FLOW.RELEASE"
        | "FLOW.RELEASE_MANY"
        | "FLOW.FAIL"
        | "FLOW.FAIL_MANY"
        | "FLOW.CANCEL"
        | "FLOW.CANCEL_MANY"
        | "FLOW.REWIND"
        | "FLOW.FORK.CANCEL"
        | "FLOW.RETENTION_CLEANUP"
        | "FLOW.EFFECT.RESERVE"
        | "FLOW.EFFECT.CONFIRM"
        | "FLOW.EFFECT.FAIL"
        | "FLOW.EFFECT.COMPENSATE"
        | "FLOW.APPROVAL.REQUEST"
        | "FLOW.APPROVAL.APPROVE"
        | "FLOW.APPROVAL.REJECT"
        | "FLOW.CIRCUIT.OPEN"
        | "FLOW.CIRCUIT.CLOSE"
        | "FLOW.BUDGET.RESERVE"
        | "FLOW.BUDGET.COMMIT"
        | "FLOW.BUDGET.RELEASE"
        | "FLOW.LIMIT.LEASE"
        | "FLOW.LIMIT.SPEND"
        | "FLOW.LIMIT.RELEASE"
        | "FLOW.SCHEDULE.CREATE"
        | "FLOW.SCHEDULE.DELETE"
        | "FLOW.SCHEDULE.FIRE"
        | "FLOW.SCHEDULE.PAUSE"
        | "FLOW.SCHEDULE.RESUME"
        | "FLOW.SCHEDULE.FIRE_DUE" => Access::Write,
        _ => Access::ReadWrite,
    }
}

/// A named partition's key: `*` for `GLOBAL`, and for a bucket of the Flows
/// without a partition, which are anyone's.
pub(super) fn partition(key: &[u8]) -> &[u8] {
    if key.eq_ignore_ascii_case(b"GLOBAL") || Partition::auto_bucket(key).is_some() {
        GLOBAL
    } else {
        key
    }
}

/// The partition when one is named, else `fallback`. An empty name is one:
/// a compact batch may give it, and is routed by it. The bucket of a Flow
/// without a partition is none: replies tell it, and clients send it back.
fn partition_or<'a>(named: Option<&'a [u8]>, fallback: &'a [u8]) -> &'a [u8] {
    named
        .filter(|name| Partition::auto_bucket(name).is_none())
        .map_or(fallback, partition)
}

/// Each Flow's partition or id.
fn each<'a>(flows: impl Iterator<Item = (&'a [u8], Option<&'a Vec<u8>>)>) -> Vec<&'a [u8]> {
    flows
        .map(|(id, own)| partition_or(own.map(Vec::as_slice), id))
        .collect()
}

/// The keys of a Flow command.
#[must_use]
pub fn flow(command: &FlowCommand) -> Vec<&[u8]> {
    match command {
        FlowCommand::Create(create) => {
            vec![partition_or(create.partition_key.as_deref(), &create.id)]
        }
        FlowCommand::CreateMany(batch) => each(
            batch
                .items
                .iter()
                .map(|item| (item.id.as_slice(), item.partition_key.as_ref())),
        ),
        FlowCommand::Get(get) => vec![partition_or(get.partition_key.as_deref(), GLOBAL)],
        FlowCommand::History(query) => {
            vec![partition_or(query.partition_key.as_deref(), GLOBAL)]
        }
        FlowCommand::Many(batch) => each(
            batch
                .items
                .iter()
                .map(|item| (item.id.as_slice(), item.partition_key.as_ref())),
        ),
        FlowCommand::ValuePut(put) => vec![partition_or(
            put.partition_key.as_deref(),
            put.named.as_ref().map_or(GLOBAL, |(owner, _)| owner),
        )],
        FlowCommand::RunSteps(steps) if !steps.items.is_empty() => each(
            steps
                .items
                .iter()
                .map(|(id, partition)| (id.as_slice(), partition.as_ref())),
        ),
        FlowCommand::SpawnChildren(spawn) => {
            let mut keys = vec![partition_or(Some(&spawn.partition_key), &spawn.parent_id)];
            let children = spawn.children.iter();
            keys.extend(each(
                children.map(|child| (child.id.as_slice(), child.partition_key.as_ref())),
            ));
            keys
        }
        FlowCommand::PolicySet(set) => vec![&set.flow_type],
        FlowCommand::PolicyGet(get) => vec![&get.flow_type],
        FlowCommand::Info(read) => vec![match &read.scope {
            Scope::Partition(Partition::Named(name)) => partition(name),
            Scope::Partition(Partition::Auto(_)) | Scope::Auto => GLOBAL,
        }],
        FlowCommand::Query(query) => vec![query.partition_key().map_or(GLOBAL, partition)],
        FlowCommand::Schedule(command) => scheduled(command),
        // A fork touches its source and its group's partition; a group
        // read or cancel, the group's partition.
        FlowCommand::Fork(command) => match command.as_ref() {
            fork::Command::Fork(fork) => vec![
                partition_or(fork.partition_key.as_deref(), &fork.id),
                &fork.group.partition,
            ],
            fork::Command::Create(create) => vec![&create.group.partition],
            fork::Command::Get(group) | fork::Command::Cancel(fork::Cancel { group, .. }) => {
                vec![&group.partition]
            }
        },
        FlowCommand::Governance(command) => governed(command),
        // The pool, and what a worker could take from.
        FlowCommand::Workers(command) => std::iter::once(partition(command.pool()))
            .chain(command.partitions().iter().map(|name| partition(name)))
            .collect(),
        // Its keys are checked where its values are (ADR-062).
        FlowCommand::ValueMget(read) if read.reader.is_some() => Vec::new(),
        FlowCommand::ValueMget(_)
        | FlowCommand::RunSteps(_)
        | FlowCommand::RetentionCleanup(_)
        | FlowCommand::QueryIndexes(_)
        | FlowCommand::Archive(archive::Command::Status { .. }) => vec![GLOBAL],
        FlowCommand::Archive(archive::Command::Get(get)) => {
            vec![partition_or(get.partition_key.as_deref(), GLOBAL)]
        }
        FlowCommand::Archive(archive::Command::List(list)) => {
            vec![partition_or(list.partition_key.as_deref(), GLOBAL)]
        }
        FlowCommand::Archive(archive::Command::Restore(restore)) => {
            vec![partition_or(restore.partition_key.as_deref(), GLOBAL)]
        }
        FlowCommand::Archive(archive::Command::Erase(erase)) => {
            vec![partition_or(erase.partition_key.as_deref(), GLOBAL)]
        }
        // One Flow, by its partition or id.
        FlowCommand::Mutate(_)
        | FlowCommand::StartAndClaim(_)
        | FlowCommand::Signal(_)
        | FlowCommand::Rewind(_)
        | FlowCommand::Effect(_) => command
            .target()
            .map_or_else(|| vec![GLOBAL], |(id, named)| vec![partition_or(named, id)]),
    }
}

/// A schedule's keys: a new one's id and its target's partition or id
/// (`*` for neither); any other schedule command touches `*`.
fn scheduled(command: &schedule::Command) -> Vec<&[u8]> {
    let schedule::Command::Create(request) = command else {
        return vec![GLOBAL];
    };
    let id = Some(request.id.as_slice()).filter(|id| !id.is_empty());
    let field = |name: &[u8]| match request.options.get(b"target")?.get(name)? {
        Term::Bin(value) if !value.is_empty() => Some(value.as_slice()),
        _ => None,
    };
    let target = partition_or(field(b"partition_key"), field(b"id").unwrap_or(GLOBAL));
    vec![id.unwrap_or(GLOBAL), target]
}

/// A governance command's keys: a record's scope; a new approval's id,
/// Flow and scope; `*` for a decision, a read of one approval, a list or
/// the overview.
fn governed(command: &governance::Command) -> Vec<&[u8]> {
    match command {
        governance::Command::Approval(approval::Command::Request(new)) => {
            let approval = &new.approval;
            let mut keys: Vec<&[u8]> = Vec::new();
            for key in [&approval.id, &approval.flow_id, &approval.scope] {
                if !key.is_empty() && !keys.contains(&key.as_slice()) {
                    keys.push(key);
                }
            }
            keys
        }
        governance::Command::Circuit(_)
        | governance::Command::Budget(_)
        | governance::Command::Limit(_) => command
            .record()
            .map_or_else(|| vec![GLOBAL], |(_, scope)| vec![scope]),
        governance::Command::Approval(_)
        | governance::Command::ApprovalList(_)
        | governance::Command::BudgetList(_)
        | governance::Command::LimitList(_)
        | governance::Command::Overview(_) => vec![GLOBAL],
    }
}

/// The keys of a claim: its partitions, or `*` without them, and the limit
/// it spends from, as a `FLOW.LIMIT.SPEND` touches it.
#[must_use]
pub fn claimed(request: &ClaimFlows) -> Vec<&[u8]> {
    let mut keys = match &request.partitions {
        Some(partitions) if !partitions.is_empty() => partitions
            .iter()
            .map(|named| partition(named.as_slice()))
            .collect(),
        _ => vec![GLOBAL],
    };
    keys.extend(request.governance.scope.as_deref());
    keys
}

/// The keys of a queue create: each Flow's partition or id.
#[must_use]
pub fn created(request: &CreateFlows) -> Vec<&[u8]> {
    each(
        request
            .flows
            .iter()
            .map(|flow| (flow.id.as_slice(), flow.partition.as_ref())),
    )
}

/// The keys of a packed queue create: each Flow's partition or id.
#[must_use]
pub fn created_packed(request: &PackedCreateFlows) -> Vec<&[u8]> {
    request
        .items
        .iter()
        .map(|item| partition_or(request.item_partition(item), request.item_id(item)))
        .collect()
}

/// The keys of queue completions: each Flow's partition or id.
#[must_use]
pub fn completed(completions: &[CompleteFlow]) -> Vec<&[u8]> {
    each(
        completions
            .iter()
            .map(|flow| (flow.id.as_slice(), flow.partition.as_ref())),
    )
}

/// The keys of packed queue completions: each Flow's partition or id.
#[must_use]
pub fn completed_packed(completions: &PackedCompleteFlows) -> Vec<&[u8]> {
    completions
        .items
        .iter()
        .map(|item| partition_or(completions.item_partition(item), completions.item_id(item)))
        .collect()
}

/// The keys of a packed lifecycle mutation batch: each Flow's partition or id.
#[must_use]
pub fn mutated_packed(batch: &PackedMutationBatch) -> Vec<&[u8]> {
    batch
        .items
        .iter()
        .map(|item| partition_or(batch.item_partition(item), batch.item_id(item)))
        .collect()
}

#[cfg(test)]
mod tests;
