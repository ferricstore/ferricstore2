//! Child groups on the shard (ADR-014 step 8), as Elixir's
//! `do_flow_spawn_children` and `flow_maybe_apply_child_terminal` apply them.
//!
//! Spawning lives in [`spawn`]; parent-close cascading lives in [`close`].
//! When a live change makes a Flow with a parent terminal, the write queues a
//! child event; the round settles the queue before it appends: same-round child
//! events targeting the same parent coalesce into one parent update and one
//! after-image WAL record carrying every child's history event in order.

use std::collections::HashSet;

use wf_application::commands::flow::children::ChildGroup;
use wf_application::commands::flow::history::{HistoryEvent, HistoryKind};
use wf_application::commands::flow::keys;
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_domain::history::EventKind;
use wf_domain::workflow::{self, WorkflowRecord};
use wf_types::version::TimestampMillis;

mod close;
mod fanin;
mod spawn;
#[cfg(test)]
mod tests;

use super::super::command::Logged;
use super::{Key, Map, ShardState, flow_key};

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

/// Records the end of a child in the group that waits for it: the group as it
/// is then. `None` when no group waits for the child.
fn finish<'a>(meta: &'a mut FlowMeta, event: &ChildEvent) -> Option<&'a ChildGroup> {
    let mut groups = meta.child_groups.iter();
    let waits = groups.find(|(_, group)| group.waits_for(&event.child));
    let id = waits.map(|(id, _)| id.clone())?;
    meta.child_groups.update(&id, |group| {
        group.finish(&event.child, &event.status, event.refs.clone());
    })?;
    meta.child_groups.get(&id)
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

fn group_events_by_parent(events: Vec<ChildEvent>) -> Vec<(Key, Vec<ChildEvent>)> {
    let mut index: Map<Key, usize> = Map::default();
    let mut grouped: Vec<(Key, Vec<ChildEvent>)> = Vec::new();
    for event in events {
        if let Some(&slot) = index.get(&event.parent) {
            if let Some((_, bucket)) = grouped.get_mut(slot) {
                bucket.push(event);
            }
        } else {
            let slot = grouped.len();
            let parent = event.parent.clone();
            index.insert(parent.clone(), slot);
            grouped.push((parent, vec![event]));
        }
    }
    grouped
}

impl ShardState {
    /// Builds a [`ChildEvent`] for a live terminal Flow with a parent, without
    /// requiring a mutable borrow of `self`.
    pub(super) fn build_child_event(
        &self,
        key: &Key,
        record: &WorkflowRecord,
        meta: Option<&FlowMeta>,
    ) -> Option<ChildEvent> {
        let meta = meta.filter(|_| self.live)?;
        let parent_id = meta.parent_flow_id.clone()?;
        let parent_partition = meta
            .parent_partition_key
            .as_deref()
            .map_or_else(|| key.0.clone(), Partition::parse);
        let reference = |kind: char, present: bool, version: u64| {
            present.then(|| keys::value_ref(&key.0, kind, &key.1, version))
        };
        Some(ChildEvent {
            parent: flow_key(parent_partition, parent_id),
            child: key.1.to_vec(),
            status: record.state().to_vec(),
            refs: (
                reference('r', record.result().is_some(), meta.result_version),
                reference('e', record.error().is_some(), meta.error_version),
            ),
            now: record.updated_at().get(),
        })
    }

    /// Queues the child event of a live change that made a Flow with a
    /// parent terminal.
    pub(super) fn note_child(
        &mut self,
        key: &Key,
        record: &WorkflowRecord,
        meta: Option<&FlowMeta>,
    ) {
        if let Some(event) = self.build_child_event(key, record, meta) {
            self.child_events.push(event);
        }
    }

    /// Applies queued child events to parents on this shard and cancels
    /// the children closed parents give up, cascading through parents and
    /// children that become terminal; returns the changes to log.
    pub(crate) fn settle_children(&mut self, wall: u64) -> Vec<Logged> {
        let mut logged = Vec::new();
        loop {
            if !self.child_events.is_empty() {
                self.settle_child_events(wall, &mut logged);
            } else if !self.closing.is_empty() {
                self.settle_closing_parents(wall, &mut logged);
            } else {
                return logged;
            }
        }
    }

    fn settle_child_events(&mut self, wall: u64, logged: &mut Vec<Logged>) {
        let events = std::mem::take(&mut self.child_events);
        if events.len() == 1 {
            if let Some(event) = events.into_iter().next() {
                let parent = event.parent.clone();
                self.child_finished_batch(wall, &parent, &[event], logged);
            }
            return;
        }
        for (parent, batch) in group_events_by_parent(events) {
            self.child_finished_batch(wall, &parent, &batch, logged);
        }
    }

    fn settle_closing_parents(&mut self, wall: u64, logged: &mut Vec<Logged>) {
        let parents = std::mem::take(&mut self.closing);
        let mut seen: HashSet<Key> = HashSet::with_capacity(parents.len());
        for parent in parents {
            if seen.insert(parent.clone())
                && let Some(change) = self.close_children(wall, &parent)
            {
                logged.push(change);
            }
        }
    }

    fn commit_parent_batch(
        &mut self,
        parent: &Key,
        flow: (WorkflowRecord, u8, Box<FlowMeta>),
        history: &mut [HistoryEvent],
        resolved_any: bool,
        logged: &mut Vec<Logged>,
    ) {
        let mut floor = self.hot(parent).map_or(0, |entry| entry.history.last_at());
        for event in history.iter_mut() {
            event.at = event.at.max(floor);
            floor = event.at;
        }
        let flow = (flow.0, flow.1, Some(flow.2));
        let was = self.put_with_events(parent.clone(), flow, history);
        if resolved_any {
            self.closing.push(parent.clone());
        }
        if let Ok(change) = self.after_image_with_events(parent, history, was) {
            logged.push(change);
        }
    }

    fn child_finished_batch(
        &mut self,
        wall: u64,
        parent: &Key,
        events: &[ChildEvent],
        logged: &mut Vec<Logged>,
    ) {
        // A parent that finished first may be on disk (ADR-016).
        if self.warm(parent).is_err() {
            return;
        }
        let at_once = if events.len() > 1 {
            self.events_at_once(parent)
        } else {
            1
        };
        if events.len() > at_once {
            for part in events.chunks(at_once) {
                self.child_finished_batch(wall, parent, part, logged);
            }
            return;
        }
        if self.try_child_finished_in_place(parent, events, logged) {
            return;
        }
        let Some(entry) = self.hot(parent) else {
            return;
        };
        let Some(mut meta) = entry.meta.as_deref().cloned() else {
            return;
        };
        let mut record = entry.record.clone();
        let priority = entry.priority;
        let mut history_events: Vec<HistoryEvent> = Vec::with_capacity(events.len());
        let mut resolved_any = false;
        let last_idx = events.len().saturating_sub(1);

        for (idx, event) in events.iter().enumerate() {
            let Some(group) = finish(&mut meta, event) else {
                continue;
            };
            // A parent that ended keeps the outcome of a late child, which
            // moves it nowhere: ended Flows stay ended.
            let ended = terminal(record.state());
            let target = group.target().filter(|_| !ended).map(<[u8]>::to_vec);
            let kind = match event.status.as_slice() {
                b"completed" => EventKind::ChildCompleted,
                b"failed" => EventKind::ChildFailed,
                _ => EventKind::ChildCancelled,
            };
            let state = target.clone().unwrap_or_else(|| record.state().to_vec());
            let due = match &target {
                Some(state) if !terminal(state) => Some(event.now),
                Some(_) => None,
                None => record.next_run_at().map(TimestampMillis::get),
            };
            if workflow::parent_spawn_in_place(
                &mut record,
                &state,
                TimestampMillis::new(event.now),
                due.map(TimestampMillis::new),
                kind,
            )
            .is_err()
            {
                break;
            }
            let is_terminal = !ended && terminal(record.state());
            if is_terminal {
                meta.terminal_until =
                    Some(event.now.max(wall).saturating_add(meta.retention_ttl_ms));
            } else if target.is_some() {
                meta.releases = 0;
            }
            let mut history_event =
                HistoryEvent::of(&record, priority, &meta, (&parent.0, &self.lists));
            history_event.kind = HistoryKind::Event(kind);
            history_events.push(history_event);
            resolved_any |= target.is_some() || is_terminal;

            // Flush immediately if the parent became terminal with more events
            // remaining so grandparent cascades observe the exact transition.
            if is_terminal && idx < last_idx {
                self.commit_parent_batch(
                    parent,
                    (record.clone(), priority, Box::new(meta.clone())),
                    &mut history_events,
                    resolved_any,
                    logged,
                );
                history_events.clear();
                resolved_any = false;
            }
        }
        if !history_events.is_empty() {
            self.commit_parent_batch(
                parent,
                (record, priority, Box::new(meta)),
                &mut history_events,
                resolved_any,
                logged,
            );
        }
    }
}
