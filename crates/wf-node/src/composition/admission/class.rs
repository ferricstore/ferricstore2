//! Which limit a request is held to, told from what it does and, for what it
//! brings a Flow, from how much that is (ADR-057).

use std::collections::BTreeMap;

use wf_application::commands::flow::children::SpawnChildren;
use wf_application::commands::flow::effect::{self, Reserve};
use wf_application::commands::flow::governance::{self, approval, budget};
use wf_application::commands::flow::many::ManyMutation;
use wf_application::commands::flow::mutate::{Change, Mutation};
use wf_application::commands::flow::signal::Signal;
use wf_application::commands::flow::{FlowCommand, fork};

/// What a Flow needs is large from here on, in bytes: more than an id, a
/// receipt or a decision takes, which every Flow of a node may wait for.
const LARGE: usize = 1_024;
/// What a child takes without its payload and values.
const CHILD: usize = 512;

/// Which limit a request is held to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Class {
    /// Starts Flows.
    New,
    /// Starts Flows a running Flow waits for.
    Children { large: bool },
    /// Leaves something with a Flow, or for one, and moves none on.
    Adds,
    /// Brings a Flow something it may need before it ends, and does not end it.
    Needs { large: bool },
    /// Any other client request.
    Other,
}

impl Class {
    pub(crate) fn of(command: &FlowCommand) -> Self {
        match command {
            FlowCommand::Create(_)
            | FlowCommand::CreateMany(_)
            | FlowCommand::StartAndClaim(_)
            | FlowCommand::RunSteps(_)
            | FlowCommand::Rewind(_) => Self::New,
            FlowCommand::Fork(command) if fork::Command::starts_flows(command) => Self::New,
            FlowCommand::SpawnChildren(spawn) => Self::Children {
                large: children(spawn) >= LARGE,
            },
            FlowCommand::ValuePut(_) => Self::Adds,
            FlowCommand::Signal(signal) if signal.transition_to.is_none() => Self::Adds,
            FlowCommand::Signal(signal) => Self::needs(signaled(signal)),
            FlowCommand::Mutate(mutation) => brought(mutation).map_or(Self::Other, Self::needs),
            FlowCommand::Effect(command) => match &**command {
                effect::Command::Reserve(reserve) => Self::needs(reserved(reserve)),
                _ => Self::Other,
            },
            FlowCommand::Governance(command) => recorded(command).map_or(Self::Other, Self::needs),
            _ => Self::Other,
        }
    }

    /// That of a batch: what its changes bring together.
    pub(crate) fn of_batch(batch: &ManyMutation) -> Self {
        let brought = batch.items.iter().filter_map(brought);
        let all = brought.reduce(usize::saturating_add);
        all.map_or(Self::Other, Self::needs)
    }

    const fn needs(bytes: usize) -> Self {
        Self::Needs {
            large: bytes >= LARGE,
        }
    }
}

fn sum(parts: impl IntoIterator<Item = usize>) -> usize {
    parts.into_iter().fold(0, usize::saturating_add)
}

fn len(bytes: Option<&Vec<u8>>) -> usize {
    bytes.map_or(0, Vec::len)
}

/// Those of a payload; how large one named by reference is only its shard
/// knows, so it is.
fn payload(given: Option<&Vec<u8>>, named: Option<&Vec<u8>>) -> usize {
    given.map_or_else(|| named.map_or(0, |_| LARGE), Vec::len)
}

fn values(values: &BTreeMap<Vec<u8>, Vec<u8>>) -> usize {
    sum(values
        .iter()
        .map(|(name, value)| name.len().saturating_add(value.len())))
}

fn children(spawn: &SpawnChildren) -> usize {
    sum(spawn.children.iter().map(|child| {
        let payload = payload(child.payload.as_ref(), child.payload_ref.as_ref());
        sum([CHILD, payload, values(&child.values)])
    }))
}

fn signaled(signal: &Signal) -> usize {
    sum([
        signal.signal.len(),
        len(signal.idempotency_key.as_ref()),
        values(&signal.values),
    ])
}

fn reserved(reserve: &Reserve) -> usize {
    let fields = reserve.fields.as_ref().map_or(0, |fields| {
        let key = len(fields.idempotency_key.as_ref());
        fields.operation_digest.len().saturating_add(key)
    });
    sum([reserve.effect_key.len(), reserve.effect_type.len(), fields])
}

/// The bytes a change brings its Flow in values or a payload when it goes on;
/// none when it brings neither. A retry is not held to it: its Flow ends after
/// so many.
fn brought(mutation: &Mutation) -> Option<usize> {
    let (Change::Transition { payload, .. } | Change::StepContinue { payload, .. }) =
        &mutation.change
    else {
        return None;
    };
    let named = mutation.payload_ref.as_ref();
    let brings = named.is_some() || payload.is_some() || !mutation.values.is_empty();
    brings.then(|| self::payload(payload.as_ref(), named).saturating_add(values(&mutation.values)))
}

/// The bytes of what it keeps for a Flow that waits for it: a question to a
/// person, or a part of a budget.
fn recorded(command: &governance::Command) -> Option<usize> {
    match command {
        governance::Command::Approval(approval::Command::Request(asked)) => {
            let reason = len(asked.approval.reason.as_ref());
            Some(reason.saturating_add(asked.approval.scope.len()))
        }
        governance::Command::Budget(budget::Command::Reserve { scope, .. }) => Some(scope.len()),
        _ => None,
    }
}
