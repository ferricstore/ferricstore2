//! A closed parent's children (Elixir's
//! `flow_maybe_cancel_children_on_parent_closed`): when a parent becomes
//! terminal, every group that asks for it (`on_parent_closed:
//! cancel_children`, the default) cancels its running children; when children
//! resolve one group and the parent goes on, only that group does. The group
//! marks them cancelled (resolving as a failure if it was open), the parent
//! records `children_cancelled`, and
//! each child is cancelled without a lease or due time; a cancelled child
//! closes its own children in turn. The parent and its children change in one
//! logged group, at the parent's time of change; one larger than the log takes
//! at once is logged in parts (ADR-055).

use wf_application::commands::flow::children::{ChildGroup, Wait};
use wf_application::commands::flow::history::{HistoryEvent, HistoryKind};
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::queue::Partition;
use wf_domain::history::EventKind;
use wf_types::version::TimestampMillis;

use super::super::super::command::Logged;
use super::super::{Key, ShardState, flow_key};
use super::{parent_next, terminal};

impl ShardState {
    /// Queues a live Flow with child groups that became terminal.
    pub(in super::super) fn note_closed(&mut self, key: &Key, meta: Option<&FlowMeta>) {
        if self.live && meta.is_some_and(|meta| !meta.child_groups.is_empty()) {
            self.closing.push(key.clone());
        }
    }

    /// Cancels the running children `parent` gives up: all of them once it
    /// closed, else those of the groups whose wait is over. A group that is
    /// still waited for keeps its children, and so does one nobody waits for
    /// until its parent closes. Returns the change to log.
    pub(super) fn close_children(&mut self, wall: u64, parent: &Key) -> Option<Logged> {
        // A parent that closed first may be on disk (ADR-016).
        self.warm(parent).ok()?;
        let closed = terminal(self.hot(parent)?.record.state());
        let gives_up = |_: &[u8], group: &ChildGroup| {
            closed || (group.resolved.is_some() && group.wait != Wait::None)
        };
        self.cancel_groups(wall, parent, gives_up)
            .map(Logged::Group)
    }

    /// Cancels the running children of the groups of `parent` that ask for
    /// it and that `gives_up` picks by id and group. The parent's after-image,
    /// which says they are cancelled, comes last in the changes: a log that
    /// ends between two parts of them (ADR-055) says so of none that runs.
    pub(super) fn cancel_groups(
        &mut self,
        wall: u64,
        parent: &Key,
        gives_up: impl Fn(&[u8], &ChildGroup) -> bool,
    ) -> Option<Vec<Logged>> {
        let entry = self.hot(parent)?;
        let existing_meta = entry.meta.as_deref()?;
        let picked =
            |id: &[u8], group: &ChildGroup| group.cancels_children() && gives_up(id, group);
        if !existing_meta
            .child_groups
            .iter()
            .any(|(id, group)| picked(id, group))
        {
            return None;
        }
        let mut meta = existing_meta.clone();
        let parent_partition = parent.0.name();
        let mut running = Vec::new();
        for (id, group) in &existing_meta.child_groups {
            if picked(id, group) {
                let cancel = |group: &mut ChildGroup| group.cancel_running(parent_partition);
                running.extend(meta.child_groups.update(id, cancel).unwrap_or_default());
            }
        }
        running.sort();
        running.dedup();
        let now = entry.record.updated_at().get();
        let next_run = entry.record.next_run_at().map(TimestampMillis::get);
        let record = parent_next(
            &entry.record,
            entry.record.state(),
            now,
            next_run,
            EventKind::ChildrenCancelled,
        )?;
        let priority = entry.priority;
        let mut history = HistoryEvent::of(&record, priority, &meta, (&parent.0, &self.lists));
        history.kind = HistoryKind::Event(EventKind::ChildrenCancelled);
        let was = self.put(
            parent.clone(),
            (record, priority, Some(Box::new(meta))),
            Some(&history),
        );
        let events = std::slice::from_ref(&history);
        let closed = self.after_image_with_events(parent, events, was).ok()?;
        let mut group = Vec::with_capacity(running.len().saturating_add(1));
        for (id, partition) in running {
            let child = flow_key(Partition::parse(&partition), id);
            group.extend(self.cancel_child(wall, &child, now));
        }
        group.push(closed);
        Some(group)
    }

    /// Cancels one child that is not terminal yet.
    fn cancel_child(&mut self, wall: u64, key: &Key, now: u64) -> Option<Logged> {
        self.warm(key).ok()?;
        let entry = self.hot(key)?;
        if terminal(entry.record.state()) {
            return None;
        }
        let mut meta = entry
            .meta
            .as_deref()
            .cloned()
            .unwrap_or_else(|| self.defaults());
        meta.terminal_until = Some(now.max(wall).saturating_add(meta.retention_ttl_ms));
        let record = parent_next(&entry.record, b"cancelled", now, None, EventKind::Cancelled)?;
        let priority = entry.priority;
        let mut history = HistoryEvent::of(&record, priority, &meta, (&key.0, &self.lists));
        history.kind = HistoryKind::Event(EventKind::Cancelled);
        let was = self.put(
            key.clone(),
            (record, priority, Some(Box::new(meta))),
            Some(&history),
        );
        self.after_image_with_events(key, std::slice::from_ref(&history), was)
            .ok()
    }
}
