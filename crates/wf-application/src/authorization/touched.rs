//! What a command touches (ADR-030, ADR-062): its keys, which a user's
//! patterns must take, and the Flows it acts on, which a temporary login
//! may be limited to by their type. A request tells both, so a transport
//! that checks one checks the other.

use crate::commands::flow::{FlowCommand, archive};
use crate::commands::queue::{
    ClaimFlows, CreateFlows, PackedCompleteFlows, PackedCreateFlows, PackedMutationBatch,
};

use super::users::Refusal;
use super::{KeyEmit, keys};

/// On which Flows a command, or one item of a batch, acts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Acts<'a> {
    /// On Flows of the type it names.
    OnType(&'a [u8]),
    /// On a Flow whose lease it holds, or on none.
    UnderLease,
    /// On Flows about which the shard asks the caller's rights.
    AtShard,
    /// On Flows whose type it does not say.
    Freely,
}

/// Takes what each item of a command acts on.
pub type ActsEmit<'a> = &'a mut dyn FnMut(Acts<'_>) -> Result<(), Refusal>;

/// The Flow commands that tell what they act on by type or lease, and those
/// a shard checks. A login of some types runs no other (ADR-062): one that is missing here is refused
/// before its request is read.
const TELL_TYPES: &[&str] = &[
    "FLOW.ARCHIVE.GET",
    "FLOW.ARCHIVE.LIST",
    "FLOW.ARCHIVE.RESTORE",
    "FLOW.CANCEL",
    "FLOW.CANCEL_MANY",
    "FLOW.CLAIM_DUE",
    "FLOW.COMPLETE",
    "FLOW.COMPLETE_AND_CLAIM",
    "FLOW.COMPLETE_MANY",
    "FLOW.CREATE",
    "FLOW.CREATE_MANY",
    "FLOW.EFFECT.COMPENSATE",
    "FLOW.EFFECT.CONFIRM",
    "FLOW.EFFECT.FAIL",
    "FLOW.EFFECT.RESERVE",
    "FLOW.EXTEND_LEASE",
    "FLOW.FAIL",
    "FLOW.FAIL_MANY",
    "FLOW.GET",
    "FLOW.POLICY.GET",
    "FLOW.POLICY.SET",
    "FLOW.PUSH.CREDIT",
    "FLOW.PUSH.SUBSCRIBE",
    "FLOW.PUSH.UNSUBSCRIBE",
    "FLOW.RECLAIM",
    "FLOW.RELEASE",
    "FLOW.RELEASE_MANY",
    "FLOW.RETRY",
    "FLOW.RETRY_MANY",
    "FLOW.RUN_STEPS_MANY",
    "FLOW.SPAWN_CHILDREN",
    "FLOW.START_AND_CLAIM",
    "FLOW.STEP_CONTINUE",
    "FLOW.TRANSITION",
    "FLOW.TRANSITION_MANY",
    "FLOW.VALUE.MGET",
    "FLOW.VALUE.PUT",
    "FLOW.WORKER_HEARTBEAT",
    "FLOW.WORKER_LEAVE",
];

/// Whether a login of some types may run `command` at all.
pub(super) fn tells_types(command: &str) -> bool {
    !command.starts_with("FLOW.") || TELL_TYPES.contains(&command)
}

/// A request whose keys and Flows can be checked.
pub trait Touched {
    /// Visits each key.
    ///
    /// # Errors
    /// The first refusal of `emit`.
    fn keys(&self, emit: KeyEmit<'_>) -> Result<(), Refusal>;

    /// Visits the key of each value it attaches to a Flow, which one must be
    /// allowed to read; not those about which the shard asks.
    ///
    /// # Errors
    /// The first refusal of `emit`.
    fn attached(&self, _emit: KeyEmit<'_>) -> Result<(), Refusal> {
        Ok(())
    }

    /// Visits what each item acts on.
    ///
    /// # Errors
    /// The first refusal of `emit`.
    fn acts(&self, emit: ActsEmit<'_>) -> Result<(), Refusal>;
}

/// What an item with this lease acts on. The Flow's own lease is compared
/// with it when the command runs.
fn under(lease: Option<&[u8]>) -> Acts<'static> {
    if lease.is_some_and(|token| !token.is_empty()) {
        Acts::UnderLease
    } else {
        Acts::Freely
    }
}

impl Touched for FlowCommand {
    fn keys(&self, emit: KeyEmit<'_>) -> Result<(), Refusal> {
        keys::visit_flow(self, emit)
    }

    fn attached(&self, emit: KeyEmit<'_>) -> Result<(), Refusal> {
        keys::visit_attached(self, emit)
    }

    fn acts(&self, emit: ActsEmit<'_>) -> Result<(), Refusal> {
        // Whose values it attaches, only the shard can tell.
        if keys::unasked(self) {
            emit(Acts::Freely)?;
        }
        match self {
            Self::Create(create) => emit(Acts::OnType(&create.flow_type)),
            Self::StartAndClaim(start) => emit(Acts::OnType(&start.create.flow_type)),
            Self::RunSteps(steps) => emit(Acts::OnType(&steps.flow_type)),
            Self::PolicySet(set) => emit(Acts::OnType(&set.flow_type)),
            Self::PolicyGet(get) => emit(Acts::OnType(&get.flow_type)),
            Self::CreateMany(batch) => batch
                .items
                .iter()
                .try_for_each(|item| emit(Acts::OnType(&item.flow_type))),
            Self::Mutate(mutation) => emit(under(mutation.lease_token.as_deref())),
            Self::Many(batch) => batch
                .items
                .iter()
                .try_for_each(|item| emit(under(item.lease_token.as_deref()))),
            // The parent by its lease, each child by its type.
            Self::SpawnChildren(spawn) => {
                emit(under(spawn.lease_token.as_deref()))?;
                spawn
                    .children
                    .iter()
                    .try_for_each(|child| emit(Acts::OnType(&child.flow_type)))
            }
            // A shared value is no Flow's.
            Self::ValuePut(put) if put.named.is_none() => emit(Acts::UnderLease),
            // A worker tells of itself. Who else works is for whoever may
            // count Flows, as a pool has no type.
            Self::Workers(command) if command.lists() => emit(Acts::Freely),
            Self::Workers(_) => emit(Acts::UnderLease),
            // Its owner is named without its type or a lease.
            Self::ValuePut(put) if put.reader.is_some() => emit(Acts::AtShard),
            Self::Get(get) if get.reader.is_some() => emit(Acts::AtShard),
            // The pack tells its type, and the node asks the reader then.
            Self::Archive(archive::Command::Get(get)) if get.reader.is_some() => {
                emit(Acts::AtShard)
            }
            Self::Archive(archive::Command::Restore(restore)) if restore.reader.is_some() => {
                emit(Acts::AtShard)
            }
            Self::Archive(archive::Command::List(list)) => emit(Acts::OnType(&list.flow_type)),
            Self::ValueMget(read) if read.reader.is_some() => emit(Acts::AtShard),
            // Every effect is checked against the lease it names.
            Self::Effect(command) if !command.reads() => emit(Acts::UnderLease),
            Self::Effect(_)
            | Self::ValuePut(_)
            | Self::Get(_)
            | Self::History(_)
            | Self::ValueMget(_)
            | Self::Signal(_)
            | Self::RetentionCleanup(_)
            | Self::Rewind(_)
            | Self::Info(_)
            | Self::Query(_)
            | Self::QueryIndexes(_)
            | Self::Schedule(_)
            | Self::Governance(_)
            | Self::Fork(_)
            | Self::Archive(_) => emit(Acts::Freely),
        }
    }
}

impl Touched for ClaimFlows {
    fn keys(&self, emit: KeyEmit<'_>) -> Result<(), Refusal> {
        keys::visit_claimed(self, emit)
    }

    fn acts(&self, emit: ActsEmit<'_>) -> Result<(), Refusal> {
        emit(Acts::OnType(&self.flow_type))
    }
}

impl Touched for CreateFlows {
    fn keys(&self, emit: KeyEmit<'_>) -> Result<(), Refusal> {
        keys::visit_created(self, emit)
    }

    fn acts(&self, emit: ActsEmit<'_>) -> Result<(), Refusal> {
        emit(Acts::OnType(&self.flow_type))
    }
}

impl Touched for PackedCreateFlows {
    fn keys(&self, emit: KeyEmit<'_>) -> Result<(), Refusal> {
        keys::visit_created_packed(self, emit)
    }

    fn acts(&self, emit: ActsEmit<'_>) -> Result<(), Refusal> {
        emit(Acts::OnType(self.flow_type.slice(&self.data)))
    }
}

/// A completion always carries its lease.
impl Touched for PackedCompleteFlows {
    fn keys(&self, emit: KeyEmit<'_>) -> Result<(), Refusal> {
        keys::visit_completed_packed(self, emit)
    }

    fn acts(&self, emit: ActsEmit<'_>) -> Result<(), Refusal> {
        emit(Acts::UnderLease)
    }
}

impl Touched for PackedMutationBatch {
    fn keys(&self, emit: KeyEmit<'_>) -> Result<(), Refusal> {
        keys::visit_mutated_packed(self, emit)
    }

    fn acts(&self, emit: ActsEmit<'_>) -> Result<(), Refusal> {
        self.items
            .iter()
            .try_for_each(|item| emit(under(item.lease_token.map(|token| token.slice(&self.data)))))
    }
}

#[cfg(test)]
pub(super) mod tests;
