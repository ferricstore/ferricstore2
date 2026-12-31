//! Flow commands beyond the queue fast path, decided on the owning shard
//! (ADR-014).
//!
//! Each command reads or changes one Flow. Eligible mutations and plain
//! creates take direct in-place paths and compact WAL records; commands with
//! extra metadata or policies log the Flow's after-image so replay stores it
//! identically.

mod create;
mod reads;

pub(super) use create::is_plain_create;

use wf_application::commands::flow::record::{FlowMeta, View};
use wf_application::commands::flow::{FlowCommand, Term};
use wf_application::commands::queue::{Partition, ServiceError};

use super::super::command::{Logged, RoundLog};
use super::key::KeyRef;
use super::{Entry, Key, ShardState};

/// A command's reply and the change to log, if any.
pub(crate) type Executed = (Result<Term, ServiceError>, Option<Logged>);

fn ok() -> Term {
    Term::text("OK")
}

const fn is_cold_direct_read(command: &FlowCommand) -> bool {
    matches!(
        command,
        FlowCommand::Query(_) | FlowCommand::Get(_) | FlowCommand::History(_)
    )
}

impl ShardState {
    /// Decides one Flow command directly into `log`, allowing eligible
    /// mutations and plain creates to emit compact WAL records without
    /// allocating intermediate `Logged` buffers.
    pub(crate) fn execute_into(
        &mut self,
        now: u64,
        command: FlowCommand,
        partition: Partition,
        log: &mut RoundLog,
    ) -> Result<Term, ServiceError> {
        match command {
            FlowCommand::Mutate(mutation) => self.mutate_into(now, &mutation, partition, log),
            FlowCommand::Create(create) => self.create_flow_into(now, *create, partition, log),
            FlowCommand::Signal(signal) => self.signal_into(now, &signal, partition, log),
            FlowCommand::StartAndClaim(start) => {
                self.start_and_claim_into(now, *start, partition, log)
            }
            other => {
                let (result, change) = self.execute(now, other, partition);
                log.extend(change);
                result
            }
        }
    }

    /// Decides one Flow command at committed time `now`; a command that
    /// carries the client's clock uses that instead, as Elixir does.
    pub(crate) fn execute(
        &mut self,
        now: u64,
        command: FlowCommand,
        partition: Partition,
    ) -> Executed {
        if !is_cold_direct_read(&command)
            && let Some((id, _)) = command.target()
            && let Err(error) = self.warm(&KeyRef::new(&partition, id))
        {
            return (Err(error), None);
        }
        match command {
            FlowCommand::Create(create) => self.create_flow(now, *create, partition),
            FlowCommand::Get(get) => (self.get_flow(now, &get, &partition), None),
            FlowCommand::History(query) => (self.history_term(&query, &partition), None),
            FlowCommand::Mutate(mutation) => self.mutate(now, &mutation, partition),
            FlowCommand::ValuePut(put) => self.value_put(now, &put, partition),
            FlowCommand::StartAndClaim(start) => self.start_and_claim(now, *start, partition),
            FlowCommand::Signal(signal) => self.signal(now, &signal, partition),
            FlowCommand::SpawnChildren(spawn) => self.spawn_children(now, *spawn, partition),
            FlowCommand::Rewind(rewind) => self.rewind(now, &rewind, partition),
            FlowCommand::Query(query) => (self.query(&query, &partition, now), None),
            FlowCommand::Effect(command) => self.effect(now, &command, partition),
            FlowCommand::Governance(command) => self.governance(now, &command),
            FlowCommand::Fork(command) => self.fork(now, *command, partition),
            // Batches and reads by reference are split over shards before
            // they reach one; policies have requests of their own; the node keeps its
            // workers itself.
            FlowCommand::Many(_)
            | FlowCommand::CreateMany(_)
            | FlowCommand::ValueMget(_)
            | FlowCommand::RunSteps(_)
            | FlowCommand::PolicySet(_)
            | FlowCommand::PolicyGet(_)
            | FlowCommand::RetentionCleanup(_)
            | FlowCommand::Info(_)
            | FlowCommand::QueryIndexes(_)
            | FlowCommand::Schedule(_)
            | FlowCommand::Workers(_)
            | FlowCommand::Archive(_) => (Err(ServiceError::Unavailable), None),
        }
    }

    /// The reply view of a Flow; its indexed state metadata key is its
    /// type's policy's now (audit gap G31).
    pub(super) fn view<'a>(
        &'a self,
        key: &'a Key,
        entry: &'a Entry,
        defaults: &'a FlowMeta,
    ) -> View<'a> {
        View {
            record: &entry.record,
            partition: &key.0,
            priority: entry.priority,
            meta: entry.meta.as_deref().unwrap_or(defaults),
            indexed_state_meta: self
                .policy(entry.record.workflow_type())
                .and_then(|installed| installed.policy.indexed_state_meta.as_deref()),
        }
    }

    /// The default fields of a Flow made by the queue fast path.
    pub(super) fn defaults(&self) -> FlowMeta {
        FlowMeta {
            retention_ttl_ms: self.retention_ms,
            ..FlowMeta::default()
        }
    }
}
