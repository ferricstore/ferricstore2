//! The fork commands on a shard (ADR-035). The source's shard reads what a
//! fork copies, as a rewind finds its event (`rewind.rs`); the group's
//! shard creates the arm's missing runs as one all-or-nothing change,
//! lists the group's runs and cancels its open ones.

use std::collections::BTreeMap;

use wf_application::commands::flow::create::CreateFlow;
use wf_application::commands::flow::fork::{self, Cancel, Command, Create, Fork, Group, Run, Seed};
use wf_application::commands::flow::mutate;
use wf_application::commands::flow::policy::FlowPolicy;
use wf_application::commands::flow::record::RETAINED_PAYLOAD;
use wf_application::commands::flow::rewind;
use wf_application::commands::flow::term::{Term, map};
use wf_application::commands::queue::{Partition, ServiceError};

use super::super::command::Logged;
use super::flow::Executed;
use super::records::Placed;
use super::{Key, ShardState, flow_key};

const TERMINAL: [&[u8]; 3] = [b"completed", b"failed", b"cancelled"];

fn rejected(text: &str) -> ServiceError {
    ServiceError::rejected(text.to_owned())
}

fn not_found() -> ServiceError {
    rejected("ERR flow fork target event not found")
}

/// A value the event named that is no longer held; a store that cannot be
/// read stays unavailable.
fn released(error: ServiceError) -> ServiceError {
    match error {
        ServiceError::Unavailable => error,
        _ => rejected("ERR flow fork target event values were released"),
    }
}

/// The bytes of the values a run copies.
fn copied(run: &CreateFlow) -> usize {
    let values = run.values.values().map(Vec::len);
    let payload = run.payload.as_ref().map(Vec::len);
    values.chain(payload).fold(0, usize::saturating_add)
}

impl ShardState {
    /// Decides a fork command in `partition`.
    pub(super) fn fork(&mut self, now: u64, command: Command, partition: Partition) -> Executed {
        match command {
            Command::Fork(fork) => (
                self.seed(now, &fork, partition).map(|seed| seed.term()),
                None,
            ),
            Command::Create(create) => match self.fork_runs(now, &create, &partition) {
                Ok(logged) => (Ok(create.reply()), logged),
                Err(error) => (Err(error), None),
            },
            Command::Get(group) => {
                let runs = self.group_runs(&group, &partition);
                (Ok(group.summary(runs)), None)
            }
            Command::Cancel(cancel) => self.cancel_group(now, &cancel, &partition),
        }
    }

    /// The source as it stood at the forked event.
    fn seed(&mut self, now: u64, fork: &Fork, partition: Partition) -> Result<Seed, ServiceError> {
        let key: Key = flow_key(partition, fork.id.clone());
        let defaults = self.defaults();
        let entry = self
            .hot(&key)
            .ok_or_else(|| rejected("ERR flow not found"))?;
        let (record, meta) = (&entry.record, entry.meta.as_deref().unwrap_or(&defaults));
        if fork::lane(record.workflow_type()).is_some() {
            return Err(rejected("ERR flow fork source is itself a fork"));
        }
        if let Some(expected) = fork.expected_version
            && expected != record.version()
        {
            return Err(ServiceError::rejected(format!(
                "ERR flow version mismatch: expected {expected}, current {}",
                record.version()
            )));
        }
        let (at, version) = rewind::event_version(&fork.to_event);
        let target = entry
            .history
            .events()
            .into_iter()
            .find(|event| version > 0 && event.version == version && event.at == at)
            .ok_or_else(not_found)?;
        match target.state.as_slice() {
            b"running" => {
                return Err(rejected(
                    "ERR flow fork target event is a claim; fork the event before it",
                ));
            }
            state if TERMINAL.contains(&state) => {
                return Err(rejected("ERR flow fork target event is terminal"));
            }
            b"" => return Err(rejected("ERR flow fork target event cannot restore state")),
            _ => {}
        }
        let store = self.cold_store();
        let payload = match target.refs[0] {
            None => None,
            Some(version) => Some(
                super::value::version_bytes((record, meta), store, RETAINED_PAYLOAD, version)
                    .ok_or_else(|| released(not_found()))?
                    .into_owned(),
            ),
        };
        let mut values: BTreeMap<Vec<u8>, Vec<u8>> =
            super::rewind::event_values(&target, meta, store)
                .map_err(released)?
                .into_iter()
                .map(|(name, value)| (name, value.bytes))
                .collect();
        let (mut attributes, mut state_meta) =
            super::rewind::fields(&target).map_err(|_| not_found())?;
        for name in [fork::SOURCE, fork::EVENT, fork::ARM] {
            attributes.remove(name);
        }
        let state_meta = state_meta
            .remove(String::from_utf8_lossy(&target.state).trim())
            .unwrap_or_default();
        // History keeps no payload reference: one still named is copied
        // when the event held no payload of its own.
        let payload_ref = payload
            .is_none()
            .then(|| meta.payload_ref.clone())
            .flatten();
        let flow_type = record.workflow_type().to_vec();
        let lane = fork::fork_type(&flow_type, &fork.group.name, &fork.arm);
        // The fork type runs under the source type's policy; its runs are
        // not archived, as what they were made from is (ADR-068).
        let policy = self
            .policy(&flow_type)
            .map(|source| FlowPolicy {
                archive: None,
                ..source.policy.clone()
            })
            .filter(|source| {
                self.policy(&lane)
                    .is_none_or(|current| current.policy != *source)
            })
            .map(|source| source.term());
        // Attached references are read here, on the source's slot, and
        // copied as values.
        for (name, reference) in super::rewind::event_refs(&target) {
            let bytes = self
                .value_bytes(now, &reference)
                .ok_or_else(|| released(not_found()))?;
            values.insert(name, bytes);
        }
        let payload = match (payload, payload_ref) {
            (None, Some(reference)) => Some(
                self.value_bytes(now, &reference)
                    .ok_or_else(|| released(not_found()))?,
            ),
            (payload, _) => payload,
        };
        Ok(Seed {
            flow_type,
            state: target.state,
            priority: target.priority,
            payload,
            values,
            attributes,
            state_meta,
            policy,
        })
    }

    /// Creates the fork's runs that are missing, all or none; a run under
    /// one of its ids from another fork refuses it.
    fn fork_runs(
        &mut self,
        wall: u64,
        create: &Create,
        partition: &Partition,
    ) -> Result<Option<Logged>, ServiceError> {
        let mut missing = Vec::new();
        for id in &create.ids {
            let key = flow_key(partition.clone(), id.clone());
            self.warm(&key)?;
            let Some(existing) = self.hot(&key) else {
                missing.push(id.clone());
                continue;
            };
            let owned = existing
                .meta
                .as_deref()
                .is_some_and(|meta| create.owns(existing.record.workflow_type(), &meta.attributes));
            if !owned {
                return Err(fork::taken());
            }
        }
        if missing.is_empty() {
            return Ok(None);
        }
        // Each run copies the source's values: too many are not even made.
        self.fit_together(copied(&create.run).saturating_mul(missing.len()))?;
        let items = missing
            .into_iter()
            .enumerate()
            .map(|(position, id)| (position, create.run(id), partition.clone()))
            .collect();
        let (replies, logged) = self.create_unit(wall, items);
        if let Some((_, Err(error))) = replies.into_iter().find(|(_, outcome)| outcome.is_err()) {
            let text = error.to_string();
            let taken = text.contains("idempotency conflict") || text.contains("exists");
            return Err(if taken { fork::taken() } else { error });
        }
        Ok(Some(Logged::Group(logged)))
    }

    /// The keys of `group`'s runs on this shard, at most
    /// [`fork::MAX_GROUP_RUNS`].
    fn group_keys(&self, group: &Group, partition: &Partition) -> Vec<Key> {
        let Some(target_part) = self.partitions.lookup(partition) else {
            return Vec::new();
        };
        self.catalog
            .part_buckets(target_part)
            .iter()
            .filter_map(|&(type_id, state_id)| {
                self.names
                    .name(type_id)
                    .is_some_and(|flow_type| group.holds(flow_type))
                    .then(|| self.catalog.get(&(type_id, state_id, target_part)))
                    .flatten()
            })
            .flat_map(|members| members.iter().map(|(_, key)| key.clone()))
            .take(fork::MAX_GROUP_RUNS)
            .collect()
    }

    /// `group`'s runs, finished ones on disk included.
    fn group_runs(&self, group: &Group, partition: &Partition) -> Vec<Run> {
        self.group_keys(group, partition)
            .into_iter()
            .filter_map(|key| {
                let entry = self.seen(&key)?;
                let record = &entry.record;
                Some(Run {
                    flow_type: record.workflow_type().to_vec(),
                    state: record.state().to_vec(),
                    version: record.version(),
                    attempts: record.attempts(),
                    updated_at_ms: record.updated_at().get(),
                    id: key.1.to_vec(),
                })
            })
            .collect()
    }

    /// Cancels every open run of the group as `FLOW.CANCEL` would; the
    /// cancels are logged as one change.
    fn cancel_group(&mut self, now: u64, cancel: &Cancel, partition: &Partition) -> Executed {
        let (mut cancelled, mut failed, mut logged) = (Vec::new(), Vec::new(), Vec::new());
        let mut terminal: u64 = 0;
        for key in self.group_keys(&cancel.group, partition) {
            let options = match self.found(&key, cancel) {
                Found::Gone => continue,
                Found::Terminal => {
                    terminal = terminal.saturating_add(1);
                    continue;
                }
                Found::Open(options) => options,
            };
            let outcome = mutate::parse("FLOW.CANCEL", &options).and_then(|mutation| {
                let (outcome, change) = self.mutate(now, &mutation, partition.clone());
                logged.extend(change);
                outcome
            });
            match outcome {
                Ok(_) => cancelled.push(key.1.to_vec()),
                Err(error) => failed.push((key.1.to_vec(), error.to_string())),
            }
        }
        let logged = (!logged.is_empty()).then_some(Logged::Group(logged));
        (Ok(cancel.reply(cancelled, terminal, failed)), logged)
    }

    /// What a group cancel finds under `key`: an open run's `FLOW.CANCEL`
    /// options carry its fence and lease, as a client's would.
    fn found(&self, key: &Key, cancel: &Cancel) -> Found {
        let entry = match self.records.get(key) {
            None => return Found::Gone,
            Some(Placed::Cold(_)) => return Found::Terminal,
            Some(Placed::Hot(entry) | Placed::Warm(entry)) => entry,
        };
        let record = &entry.record;
        if TERMINAL.contains(&record.state()) {
            return Found::Terminal;
        }
        let mut fields = vec![
            ("id", Term::Bin(key.1.to_vec())),
            ("partition_key", Term::Bin(cancel.group.partition.clone())),
            ("reason", Term::Bin(cancel.reason.clone())),
            ("fencing_token", Term::int(record.fence().get())),
        ];
        if let Some(lease) = record.lease() {
            fields.push(("lease_token", Term::Bin(lease.token.as_bytes().to_vec())));
        }
        Found::Open(map(fields))
    }
}

/// A run a group cancel visits.
enum Found {
    /// No longer stored.
    Gone,
    /// Finished already.
    Terminal,
    /// Open: the options that cancel it.
    Open(Term),
}
