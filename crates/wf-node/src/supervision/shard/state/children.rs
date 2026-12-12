//! Child groups on the shard (ADR-014 step 8), as Elixir's
//! `do_flow_spawn_children` and `flow_maybe_apply_child_terminal` apply them.
//!
//! Spawning lives in [`spawn`]; parent-close cascading lives in [`close`].
//! When a live change makes a Flow with a parent terminal, the write queues a
//! child event; the round settles the queue before it appends: the parent's
//! open group records the child's status and references, and a resolved group
//! moves the parent to its success or failure state and makes it due.

use wf_application::commands::flow::history::{HistoryEvent, HistoryKind};
use wf_application::commands::flow::keys;
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_domain::history::EventKind;
use wf_domain::workflow::{self, WorkflowRecord};
use wf_types::version::TimestampMillis;

mod close;
mod spawn;

use super::super::command::Logged;
use super::{Key, ShardState, flow_key};

/// A child that became terminal, for its parent's group.
pub(crate) struct ChildEvent {
    pub(crate) parent: Key,
    pub(crate) child: Vec<u8>,
    pub(crate) status: Vec<u8>,
    pub(crate) refs: (Option<Vec<u8>>, Option<Vec<u8>>),
    pub(crate) now: u64,
}

fn rejected(text: &str) -> ServiceError {
    ServiceError::rejected(text.to_owned())
}

pub(super) fn terminal(state: &[u8]) -> bool {
    matches!(state, b"completed" | b"failed" | b"cancelled")
}

/// A parent record changed by its children: new state and version, no
/// lease; `due` decides its next run time.
pub(super) fn parent_next(
    record: &WorkflowRecord,
    state: &[u8],
    now: u64,
    due: Option<u64>,
    kind: EventKind,
) -> Option<WorkflowRecord> {
    let mut next = record.clone();
    workflow::parent_spawn_in_place(
        &mut next,
        state,
        TimestampMillis::new(now),
        due.map(TimestampMillis::new),
        kind,
    )
    .ok()?;
    Some(next)
}

impl ShardState {
    /// Queues the child event of a live change that made a Flow with a
    /// parent terminal.
    pub(super) fn note_child(
        &mut self,
        key: &Key,
        record: &WorkflowRecord,
        meta: Option<&FlowMeta>,
    ) {
        let Some(meta) = meta.filter(|_| self.live) else {
            return;
        };
        let Some(parent_id) = meta.parent_flow_id.clone() else {
            return;
        };
        let parent_partition = meta
            .parent_partition_key
            .as_deref()
            .map_or_else(|| key.0.clone(), Partition::parse);
        let reference = |kind: char, present: bool, version: u64| {
            present.then(|| keys::value_ref(&key.0, kind, &key.1, version))
        };
        self.child_events.push(ChildEvent {
            parent: flow_key(parent_partition, parent_id),
            child: key.1.clone(),
            status: record.state().to_vec(),
            refs: (
                reference('r', record.result().is_some(), meta.result_version),
                reference('e', record.error().is_some(), meta.error_version),
            ),
            now: record.updated_at().get(),
        });
    }

    /// Applies queued child events to parents on this shard and cancels
    /// the children closed parents give up, cascading through parents and
    /// children that become terminal; returns the changes to log.
    pub(crate) fn settle_children(&mut self, wall: u64) -> Vec<Logged> {
        let mut logged = Vec::new();
        loop {
            if !self.child_events.is_empty() {
                let events = std::mem::take(&mut self.child_events);
                logged.extend(
                    events
                        .iter()
                        .filter_map(|event| self.child_finished(wall, event)),
                );
            } else if !self.closing.is_empty() {
                let parents = std::mem::take(&mut self.closing);
                logged.extend(
                    parents
                        .iter()
                        .filter_map(|parent| self.close_children(wall, parent)),
                );
            } else {
                return logged;
            }
        }
    }

    fn child_finished(&mut self, wall: u64, event: &ChildEvent) -> Option<Logged> {
        // A parent that finished first may be on disk (ADR-016).
        self.warm(&event.parent).ok()?;
        let entry = self.hot(&event.parent)?;
        let mut meta = entry.meta.as_deref()?.clone();
        let group = meta
            .child_groups
            .values_mut()
            .find(|group| group.waits_for(&event.child))?;
        group.finish(&event.child, &event.status, event.refs.clone());
        let target = group.target().map(<[u8]>::to_vec);
        let kind = match event.status.as_slice() {
            b"completed" => EventKind::ChildCompleted,
            b"failed" => EventKind::ChildFailed,
            _ => EventKind::ChildCancelled,
        };
        let state = target
            .clone()
            .unwrap_or_else(|| entry.record.state().to_vec());
        let due = match &target {
            Some(state) if !terminal(state) => Some(event.now),
            Some(_) => None,
            None => entry.record.next_run_at().map(TimestampMillis::get),
        };
        let record = parent_next(&entry.record, &state, event.now, due, kind)?;
        if terminal(record.state()) {
            meta.terminal_until = Some(event.now.max(wall).saturating_add(meta.retention_ttl_ms));
        }
        let priority = entry.priority;
        let mut history_event = HistoryEvent::of(&record, priority, &meta, &event.parent.0);
        history_event.kind = HistoryKind::Event(kind);
        self.put(
            event.parent.clone(),
            (record, priority, Some(Box::new(meta))),
            Some(&history_event),
        );
        // A resolved group may cancel the children still running.
        self.closing.push(event.parent.clone());
        self.after_image(&event.parent).ok()
    }
}
