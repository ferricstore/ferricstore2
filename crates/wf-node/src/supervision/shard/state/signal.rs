//! `FLOW.SIGNAL` on the owning shard (ADR-014 step 7, Wave 10B): plain signals
//! without named values, idempotency keys, policies, or terminal targets mutate
//! the Flow in place and emit a compact `SIGNAL` (`22`) delta WAL record;
//! signals with values, idempotency keys, policies, or terminal records fall
//! back to the full after-image path.

use wf_application::commands::flow::history::{self, HistoryEvent, HistoryKind};
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::flow::signal::Signal;
use wf_application::commands::flow::term::Term;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_domain::workflow::{self, Outcome, ValueSlot, WorkflowRecord};
use wf_types::version::TimestampMillis;

use super::super::command::{Logged, RoundLog};
use super::catalog::{catalog_insert_in, catalog_remove_in};
use super::cold::names::STATE_RUNNING;
use super::fifo;
use super::flow::Executed;
use super::key::KeyRef;
use super::store::{DirectAttempt, NonTerminalMove};
use super::value::write_values;
use super::{Key, ShardState, flow_key};

/// Arguments for [`ShardState::apply_signal_direct`].
#[derive(Clone, Copy)]
pub(super) struct SignalDirectArgs<'a> {
    pub(super) now: u64,
    pub(super) partition: &'a Partition,
    pub(super) id: &'a [u8],
    pub(super) signal: &'a [u8],
    pub(super) if_state: &'a [Vec<u8>],
    pub(super) transition_to: Option<&'a [u8]>,
    pub(super) run_at: Option<u64>,
    pub(super) replay: bool,
}

fn rejected(text: &str) -> ServiceError {
    ServiceError::rejected(text.to_owned())
}

fn terminal(state: &[u8]) -> bool {
    matches!(state, b"completed" | b"failed" | b"cancelled")
}

/// A signal is refused for a Flow outside its `if_state`, whether it moves
/// the Flow or only records itself; with no `if_state`, any state will do.
fn check_state(current_state: &[u8], if_state: &[Vec<u8>]) -> Result<(), ServiceError> {
    if if_state.is_empty() || if_state.iter().any(|state| state == current_state) {
        return Ok(());
    }
    Err(rejected("ERR flow state mismatch"))
}

fn check_transition_guards(
    current_state: &[u8],
    if_state: &[Vec<u8>],
    target: &[u8],
) -> Result<(), ServiceError> {
    if terminal(current_state) {
        return Err(rejected("ERR flow is terminal; use FLOW.REWIND"));
    }
    if if_state.is_empty() {
        return Err(rejected("ERR flow signal transition requires if_state"));
    }
    check_state(current_state, if_state)?;
    if terminal(target) {
        return Err(rejected(
            "ERR terminal flow state requires FLOW.COMPLETE, FLOW.FAIL, or FLOW.CANCEL",
        ));
    }
    Ok(())
}

/// Applies `signal` to a cloned record (used only on the full-metadata fallback).
fn signaled(record: &WorkflowRecord, signal: &Signal, now: u64) -> Option<WorkflowRecord> {
    let mut next = record.clone();
    let run_at = signal
        .transition_to
        .is_some()
        .then(|| TimestampMillis::new(signal.run_at_ms.unwrap_or(now)));
    workflow::signal_in_place(
        &mut next,
        TimestampMillis::new(now),
        signal.transition_to.as_deref(),
        run_at,
    )
    .ok()?;
    Some(next)
}

fn is_plain_signal(signal: &Signal) -> bool {
    signal.values.is_empty()
        && signal.value_refs.is_empty()
        && signal.drop_values.is_empty()
        && signal.override_values.is_empty()
        && signal.idempotency_key.is_none()
}

/// Whether a signal on a Flow with `meta` logs its after-image: what it
/// changes there, or the indexes over it, has no compact form. A signal that
/// `moves` a Flow sets its count of releases back (ADR-048).
fn needs_after_image(meta: &FlowMeta, moves: bool) -> bool {
    meta.governance.is_some()
        || meta.max_active_ms.is_some()
        || !meta.attributes.is_empty()
        || !meta.indexed_attributes.is_empty()
        || (moves && meta.releases > 0)
}

impl ShardState {
    /// `FLOW.SIGNAL` directly into `log`, taking the zero-clone in-place +
    /// compact delta WAL path when no values, idempotency keys, policies, or
    /// terminal records are involved.
    pub(super) fn signal_into(
        &mut self,
        wall: u64,
        signal: &Signal,
        partition: Partition,
        log: &mut RoundLog,
    ) -> Result<Term, ServiceError> {
        if is_plain_signal(signal) {
            let now = signal.now_ms.unwrap_or(wall);
            let run_at = signal
                .transition_to
                .is_some()
                .then(|| signal.run_at_ms.unwrap_or(now));
            match self.apply_signal_direct(
                SignalDirectArgs {
                    now,
                    partition: &partition,
                    id: &signal.id,
                    signal: &signal.signal,
                    if_state: &signal.if_state,
                    transition_to: signal.transition_to.as_deref(),
                    run_at,
                    replay: false,
                },
                Some(log),
            )? {
                DirectAttempt::Applied(_) => return Ok(Term::text("OK")),
                DirectAttempt::Fallback => {}
            }
        }
        self.warm(&KeyRef::new(&partition, &signal.id))?;
        let (result, change) = self.signal(wall, signal, partition);
        log.extend(change);
        result
    }

    /// In-place `FLOW.SIGNAL` handler shared by live fast path and WAL replay.
    pub(super) fn apply_signal_direct(
        &mut self,
        args: SignalDirectArgs<'_>,
        log: Option<&mut RoundLog>,
    ) -> Result<DirectAttempt<Outcome>, ServiceError> {
        if args.replay && self.records.has_stub_ref(args.partition, args.id) {
            let key = flow_key(args.partition.clone(), args.id.to_vec());
            self.warm(&key)?;
        }
        let Some((slot_id, key, entry)) = self.records.hot_slot_kv_mut_ref(args.partition, args.id)
        else {
            if self.records.has_stub_ref(args.partition, args.id) {
                return Ok(DirectAttempt::Fallback);
            }
            return Err(rejected("ERR flow not found"));
        };
        if !args.replay {
            if terminal(entry.record.state())
                || self
                    .policies
                    .get(entry.record.workflow_type())
                    .is_some_and(|installed| installed.flags.blocks_direct_transition())
                || args.transition_to == Some(b"running")
                || entry
                    .meta
                    .as_deref()
                    .is_some_and(|meta| needs_after_image(meta, args.transition_to.is_some()))
            {
                return Ok(DirectAttempt::Fallback);
            }
            let state = entry.record.state();
            match args.transition_to {
                Some(target) => check_transition_guards(state, args.if_state, target)?,
                None => check_state(state, args.if_state)?,
            }
        }
        let old_state_id = entry.state_id;
        let old_due = Self::queue_due(entry);
        let old_updated = entry.record.updated_at().get();
        let old_sequence = entry.sequence;
        let has_big_inline = ValueSlot::ALL.iter().any(|slot| {
            entry
                .record
                .value(*slot)
                .is_some_and(|val| val.len() > 64 * 1024)
        });
        let entered = args.transition_to.is_some_and(|target| {
            fifo::logical_state(&entry.record) != target && !terminal(target)
        });
        let run_at = args.transition_to.map(|_| args.run_at.unwrap_or(args.now));
        workflow::signal_in_place(
            &mut entry.record,
            TimestampMillis::new(args.now),
            args.transition_to,
            run_at.map(TimestampMillis::new),
        )
        .map_err(|_| ServiceError::Unavailable)?;

        let key: Key = key.clone();
        let (type_id, part_id, priority) = (entry.type_id, entry.part_id, entry.priority);
        let new_updated = entry.record.updated_at().get();
        let defaults = FlowMetaDefaults::new(self.retention_ms);
        let meta_ref = entry.meta.as_deref().unwrap_or(&defaults.meta);
        let cap = entry
            .meta
            .as_deref()
            .map_or_else(history::default_cap, |meta| meta.history_max_events);
        let mut event = HistoryEvent::of(&entry.record, priority, meta_ref, (&key.0, &self.lists));
        event.kind = HistoryKind::Signaled;
        event.extras[3] = Some(args.signal.to_vec().into());
        entry.history.push(&event, self.tally.recording(cap));

        if let Some(log) = log {
            log.push_signal_raw(
                args.now,
                &key.0,
                &key.1,
                args.signal,
                args.transition_to,
                run_at,
            );
        }

        if let Some(target) = args.transition_to {
            self.finish_signal_transition(
                &key,
                (slot_id, type_id, part_id, priority),
                (old_state_id, target, entered),
                (old_due, run_at),
                (old_updated, new_updated, old_sequence),
            );
            if old_state_id == STATE_RUNNING && has_big_inline {
                self.cold.placing.note(&key);
            }
        } else if new_updated != old_updated {
            catalog_remove_in(
                &mut self.catalog,
                (type_id, old_state_id, part_id),
                (old_updated, old_sequence),
            );
            catalog_insert_in(
                &mut self.catalog,
                (type_id, old_state_id, part_id),
                &key,
                (new_updated, old_sequence),
            );
        }
        Ok(DirectAttempt::Applied(Outcome::Changed))
    }

    fn finish_signal_transition(
        &mut self,
        key: &Key,
        (slot_id, type_id, part_id, priority): (super::records::SlotId, u32, u32, u8),
        (old_state_id, target, entered): (u32, &[u8], bool),
        (old_due, new_due): (Option<u64>, Option<u64>),
        (old_updated, new_updated, old_sequence): (u64, u64, u64),
    ) {
        let new_state_id = self.names.id(target).unwrap_or(u32::MAX);
        let new_due = (new_state_id != STATE_RUNNING).then_some(new_due).flatten();
        let new_sequence = if entered {
            let seq = self.next_sequence;
            self.next_sequence = self.next_sequence.saturating_add(1);
            seq
        } else {
            old_sequence
        };
        if let Some(entry) = self.records.slot_mut(slot_id) {
            entry.state_id = new_state_id;
            entry.sequence = new_sequence;
        }
        self.note_arrival(type_id, new_state_id, part_id, priority);
        self.move_nonterminal_indexes(
            key,
            NonTerminalMove {
                slot_id,
                type_id,
                part_id,
                priority,
                old_state_id,
                new_state_id,
                old_due,
                new_due,
                old_updated,
                new_updated,
                old_sequence,
                new_sequence,
            },
        );
    }

    /// `FLOW.SIGNAL` on the shard owning its Flow (full after-image fallback).
    pub(crate) fn signal(&mut self, wall: u64, signal: &Signal, partition: Partition) -> Executed {
        match self.try_signal(wall, signal, partition) {
            Ok(logged) => (Ok(Term::text("OK")), logged),
            Err(error) => (Err(error), None),
        }
    }

    fn try_signal(
        &mut self,
        wall: u64,
        signal: &Signal,
        partition: Partition,
    ) -> Result<Option<Logged>, ServiceError> {
        let now = signal.now_ms.unwrap_or(wall);
        let key: Key = flow_key(partition, signal.id.clone());
        let defaults = self.defaults();
        let entry = self
            .hot(&key)
            .ok_or_else(|| rejected("ERR flow not found"))?;
        let mut meta = entry.meta.as_deref().cloned().unwrap_or(defaults);
        let digest = signal.digest();
        if let Some(key) = &signal.idempotency_key {
            match meta.signal_keys.get(key) {
                Some(stored) if *stored == digest => return Ok(None),
                Some(_) => return Err(rejected("ERR flow signal idempotency conflict")),
                None => {}
            }
        }
        let state = entry.record.state();
        match &signal.transition_to {
            Some(target) => check_transition_guards(state, &signal.if_state, target)?,
            None => check_state(state, &signal.if_state)?,
        }
        let priority = entry.priority;
        let record = signaled(&entry.record, signal, now).ok_or(ServiceError::Unavailable)?;
        // A move into a FIFO state needs a named partition, checked before
        // any value is written. A passive signal enters no lane, so it is
        // not checked (Elixir also refuses one on a claimed FIFO Flow).
        if signal.transition_to.is_some() {
            self.fifo_entry(&record, priority, Some(signal.partition_key.is_some()))?;
            meta.releases = 0;
        }
        let at = (&key.0, Some(&key));
        self.check_attached(signal.reader.as_ref(), at, signal.attached())?;
        write_values(&mut meta, &signal.values, &signal.override_values)?;
        super::value::drop_values(&mut meta, &signal.drop_values);
        super::value::attach(&mut meta, &signal.value_refs, &key.0)?;
        if let Some(key) = &signal.idempotency_key {
            meta.signal_keys.insert(key.clone(), digest);
        }
        let mut event = HistoryEvent::of(&record, priority, &meta, (&key.0, &self.lists));
        event.kind = HistoryKind::Signaled;
        event.extras[3] = Some(signal.signal.clone().into());
        let events = std::slice::from_ref(&event);
        self.fits(&key, (&record, priority, Some(&meta)), events)?;
        let was = self.put(
            key.clone(),
            (record, priority, Some(Box::new(meta))),
            Some(&event),
        );
        self.after_image_with_events(&key, events, was).map(Some)
    }
}

struct FlowMetaDefaults {
    meta: FlowMeta,
}

impl FlowMetaDefaults {
    fn new(retention_ms: u64) -> Self {
        Self {
            meta: FlowMeta {
                retention_ttl_ms: retention_ms,
                ..FlowMeta::default()
            },
        }
    }
}
