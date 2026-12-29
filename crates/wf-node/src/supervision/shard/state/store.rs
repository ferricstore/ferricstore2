//! Storing a Flow's new state (ADR-014): one place keeps the claim and
//! removal indexes and the history in step with every write.

mod direct;

pub(super) use direct::{
    CancelArgs, ClaimSlotArgs, CompleteArgs, CreateArgs, DirectAttempt, ExtendLeaseArgs, FailArgs,
    NonTerminalMove, RetryArgs, StepContinueArgs, TransitionArgs,
};

use wf_application::commands::flow::history::{self, HistoryEvent, LastLists};
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_domain::workflow::{
    self, CommittedCommand, InPlaceChange, InPlaceDecision, Outcome, WorkflowRecord,
};

use super::changed::Was;
use super::events::History;
use super::tally::Tally;
use super::{Entry, Key, ShardState, fifo, placed};

fn terminal(state: &[u8]) -> bool {
    matches!(state, b"completed" | b"failed" | b"cancelled")
}

fn record_history(
    entry: &mut Entry,
    place: (&Partition, &LastLists),
    appended: &[HistoryEvent],
    (tally, was_running): (&mut Tally, bool),
) {
    let cap = entry
        .meta
        .as_deref()
        .map_or_else(history::default_cap, |meta| meta.history_max_events);
    if appended.is_empty() {
        entry.history.push_record(
            &entry.record,
            entry.priority,
            entry.meta.as_deref(),
            place,
            tally.recording_of(cap, was_running),
        );
        return;
    }
    for event in appended {
        entry
            .history
            .push(event, tally.recording_of(cap, was_running));
    }
}

/// What storing a Flow's new state reads of its previous one.
#[derive(Clone, Copy)]
struct Before {
    terminal: bool,
    running: bool,
    version: u64,
    /// Whether the new state is another non-terminal logical state.
    entered: bool,
}

/// Whether `record` is in a non-terminal logical state other than
/// `before`.
fn entered(before: &[u8], record: &WorkflowRecord) -> bool {
    before != fifo::logical_state(record) && !terminal(record.state())
}

/// A logical state copied before a change in place, on the stack when it
/// fits (state names are short), so the copy allocates nothing.
enum Copied {
    Inline([u8; 32], usize),
    Heap(Vec<u8>),
}

impl Copied {
    fn of(bytes: &[u8]) -> Self {
        let mut inline = [0_u8; 32];
        match inline.get_mut(..bytes.len()) {
            Some(prefix) => {
                prefix.copy_from_slice(bytes);
                Self::Inline(inline, bytes.len())
            }
            None => Self::Heap(bytes.to_vec()),
        }
    }

    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Inline(bytes, length) => bytes.get(..*length).unwrap_or_default(),
            Self::Heap(bytes) => bytes,
        }
    }
}

impl ShardState {
    /// Stores a reducer write, keeping the record's priority and fields.
    pub(super) fn store(&mut self, key: Key, record: WorkflowRecord, new_priority: Option<u8>) {
        let mut previous = self.take_entry(&key);
        let priority = previous
            .as_ref()
            .map_or(new_priority.unwrap_or(0), |previous| previous.priority);
        // Moved, not copied: `write` reads only the previous record and
        // history.
        let meta = previous.as_mut().and_then(|previous| previous.meta.take());
        let _replaced = self.write(key, (record, priority, meta), previous, &[]);
    }

    /// Stores a whole Flow, replacing any record under its key; `event` is
    /// the change's own history event when it carries more than the record
    /// shows (a retry's audit). Returns what the Flow was, for its log
    /// ([`super::changed`]).
    pub(super) fn put(
        &mut self,
        key: Key,
        flow: (WorkflowRecord, u8, Option<Box<FlowMeta>>),
        event: Option<&HistoryEvent>,
    ) -> Option<Was> {
        self.put_with_events(
            key,
            flow,
            event.map(std::slice::from_ref).unwrap_or_default(),
        )
    }

    pub(super) fn put_with_events(
        &mut self,
        key: Key,
        flow: (WorkflowRecord, u8, Option<Box<FlowMeta>>),
        events: &[HistoryEvent],
    ) -> Option<Was> {
        self.stores(flow.2.as_deref());
        let flow = self.stamped(flow);
        let previous = self.take_entry(&key);
        self.write(key, flow, previous, events)
    }

    /// Stores a logged after-image: it carries the value versions its
    /// change kept, so the Flow keeps the ones it had too (perf note P2).
    pub(super) fn put_logged(
        &mut self,
        key: Key,
        (record, priority, mut meta): (WorkflowRecord, u8, Option<Box<FlowMeta>>),
        events: &[HistoryEvent],
    ) {
        self.stores(meta.as_deref());
        if meta
            .as_deref()
            .is_some_and(|meta| !meta.retained.is_empty())
        {
            // It may now keep more than the budget in memory (ADR-016
            // phase D).
            self.kept_new(&key);
        }
        let mut previous = self.take_entry(&key);
        let had = previous
            .as_mut()
            .and_then(|previous| previous.meta.as_deref_mut());
        if let (Some(meta), Some(had)) = (meta.as_deref_mut(), had) {
            // The few logged versions go into the many kept, not the
            // other way round.
            let mut kept = std::mem::take(&mut had.retained);
            kept.extend(std::mem::take(&mut meta.retained));
            meta.retained = kept;
        }
        let flow = self.stamped((record, priority, meta));
        let _replaced = self.write(key, flow, previous, events);
    }

    /// Stores a whole Flow with the events its change appended, in order;
    /// a change that went through several versions at once (a step chain,
    /// or its replay) appends each.
    pub(super) fn put_events(
        &mut self,
        key: Key,
        flow: (WorkflowRecord, u8, Option<Box<FlowMeta>>),
        events: &[HistoryEvent],
    ) -> Option<Was> {
        let flow = self.stamped(flow);
        let previous = self.take_entry(&key);
        self.write(key, flow, previous, events)
    }

    /// A live whole-Flow write records the attribute names its type's
    /// policy indexes now, as Elixir refreshes them on each write (ADR-014
    /// step 11; a policy change is future-only for them, as in Elixir);
    /// replay keeps the logged ones. The state metadata key is read from
    /// the policy instead (audit gap G31).
    /// Reducer writes (`store`) keep the names the Flow had, since their
    /// replay could not see the policy of the moment.
    fn stamped(
        &self,
        (record, priority, mut meta): (WorkflowRecord, u8, Option<Box<FlowMeta>>),
    ) -> (WorkflowRecord, u8, Option<Box<FlowMeta>>) {
        if let (true, Some(meta)) = (self.live, meta.as_mut()) {
            let policy = self
                .policy(record.workflow_type())
                .map(|installed| &installed.policy);
            meta.indexed_attributes = policy
                .and_then(|policy| policy.indexed_attributes.clone())
                .unwrap_or_default();
        }
        (record, priority, meta)
    }

    /// Inserts the new state of a Flow; a new version appends its history
    /// event to the history the Flow had. Returns what it replaced.
    fn write(
        &mut self,
        key: Key,
        (record, priority, meta): (WorkflowRecord, u8, Option<Box<FlowMeta>>),
        previous: Option<Box<Entry>>,
        appended: &[HistoryEvent],
    ) -> Option<Was> {
        let type_id = self.names.id(record.workflow_type()).unwrap_or(u32::MAX);
        let state_id = self.names.id(record.state()).unwrap_or(u32::MAX);
        // The Flow keeps its box across changes.
        let (boxed, before, was) = if let Some(mut boxed) = previous {
            let before = Before {
                terminal: terminal(boxed.record.state()),
                running: boxed.record.state() == b"running",
                version: boxed.record.version(),
                entered: entered(fifo::logical_state(&boxed.record), &record),
            };
            self.note_taken_back(&boxed, (&record, meta.as_deref()));
            // The holds of values still on disk pass to the new fields.
            let held = boxed
                .meta
                .as_deref_mut()
                .map(|meta| std::mem::take(&mut meta.placed))
                .unwrap_or_default();
            let was = Was::replaced(
                std::mem::replace(&mut boxed.record, record),
                std::mem::replace(&mut boxed.meta, meta),
            );
            boxed.priority = priority;
            boxed.type_id = type_id;
            boxed.state_id = state_id;
            placed::carry(&mut boxed, held, || self.defaults());
            (boxed, Some(before), Some(was))
        } else {
            let part_id = self.partitions.id(&key.0);
            let entry = Entry {
                record,
                priority,
                type_id,
                state_id,
                part_id,
                sequence: 0,
                meta,
                history: History::default(),
            };
            (Box::new(entry), None, None)
        };
        let had = was.as_ref().and_then(Was::fields);
        self.hold_added(&key, boxed.meta.as_deref(), had);
        self.store_box(key, boxed, before, appended);
        was
    }

    /// Decides `command` for the Flow under `key` and stores what it
    /// changes: a claim or completion in the Flow's own record (ADR-015),
    /// anything else through the reducer, which changes a copy.
    pub(super) fn decide(
        &mut self,
        key: Key,
        command: &CommittedCommand,
        priority: Option<u8>,
    ) -> Result<Outcome, ServiceError> {
        self.warm(&key)?;
        if let Some(entry) = self.hot(&key) {
            match workflow::decide_in_place(&entry.record, command).map_err(ServiceError::Domain)? {
                InPlaceDecision::Keep(outcome) => return Ok(outcome),
                InPlaceDecision::Change(change) => {
                    self.change(&key, change, command);
                    return Ok(Outcome::Changed);
                }
                InPlaceDecision::Elsewhere => {}
            }
        }
        let current = self.hot(&key).map(|entry| &entry.record);
        let (outcome, write, _history) = workflow::reduce(current, command)
            .map_err(ServiceError::Domain)?
            .into_parts();
        if let Some(write) = write {
            self.store(key, write.record, priority);
        }
        Ok(outcome)
    }

    /// Makes `change`, decided against the Flow under `key` for `command`,
    /// in the Flow's own record instead of a copy (ADR-015), then keeps its
    /// indexes and history in step as [`Self::write`] does.
    fn change(&mut self, key: &Key, change: InPlaceChange, command: &CommittedCommand) {
        let Some(mut entry) = self.take_entry(key) else {
            return;
        };
        let logical = Copied::of(fifo::logical_state(&entry.record));
        let was = entry.record.state();
        let (was_terminal, was_running) = (terminal(was), was == b"running");
        let version = entry.record.version();
        change.apply(&mut entry.record, command);
        entry.state_id = self.names.id(entry.record.state()).unwrap_or(u32::MAX);
        let before = Before {
            terminal: was_terminal,
            running: was_running,
            version,
            entered: entered(logical.as_slice(), &entry.record),
        };
        self.store_box(key.clone(), entry, Some(before), &[]);
    }

    /// Stores `boxed`, a Flow's new state in its own box, against what its
    /// previous state was (`before`; none for a new Flow).
    fn store_box(
        &mut self,
        key: Key,
        mut boxed: Box<Entry>,
        before: Option<Before>,
        appended: &[HistoryEvent],
    ) {
        let was_terminal = before.is_some_and(|before| before.terminal);
        let was_running = before.is_some_and(|before| before.running);
        self.note_credit(was_running, &boxed.record, boxed.meta.as_deref());
        if !was_terminal && terminal(boxed.record.state()) {
            self.note_child(&key, &boxed.record, boxed.meta.as_deref());
            self.note_closed(&key, boxed.meta.as_deref());
            self.note_scheduled(&key, boxed.meta.as_deref());
        }
        // A Flow that enters another logical state takes a new place in
        // its FIFO lane, as Elixir stamps `state_enter_seq`.
        if before.is_none_or(|before| before.entered) {
            boxed.sequence = self.sequence();
        }
        if before.is_none_or(|before| boxed.record.version() > before.version) {
            record_history(
                &mut boxed,
                (&key.0, &self.lists),
                appended,
                (&mut self.tally, was_running),
            );
        }
        self.insert(key, boxed);
    }

    /// Puts a Flow back exactly as it was, history included.
    pub(super) fn reinstate(
        &mut self,
        key: Key,
        (record, priority, meta, events): (WorkflowRecord, u8, Option<Box<FlowMeta>>, History),
    ) {
        let sequence = match self.take_entry(&key) {
            Some(previous) => previous.sequence,
            None => self.sequence(),
        };
        let type_id = self.names.id(record.workflow_type()).unwrap_or(u32::MAX);
        let state_id = self.names.id(record.state()).unwrap_or(u32::MAX);
        let part_id = self.partitions.id(&key.0);
        self.insert(
            key,
            Box::new(Entry {
                record,
                priority,
                type_id,
                state_id,
                part_id,
                sequence,
                meta,
                history: events,
            }),
        );
    }

    pub(super) fn sequence(&mut self) -> u64 {
        let sequence = self.next_sequence;
        self.next_sequence = self.next_sequence.saturating_add(1);
        sequence
    }

    /// Removes a record and its index entries.
    pub(super) fn take_entry(&mut self, key: &Key) -> Option<Box<Entry>> {
        let (slot_id, previous) = self.take_slot_with_id(key)?;
        self.unindex(key, slot_id, &previous);
        self.unschedule_removal(&previous);
        self.unschedule_deadline(&previous);
        Some(previous)
    }

    fn insert(&mut self, key: Key, mut entry: Box<Entry>) {
        self.note_values(&key, &mut entry);
        self.schedule_removal(&key, &entry);
        self.schedule_deadline(&key, &entry);
        if terminal(entry.record.state()) {
            self.cold.demote.push_back(key.clone());
        }
        self.index_and_put(key, *entry);
    }
}
