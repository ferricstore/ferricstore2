//! In-place non-resolving child fan-in updates for hot, unleased parent Flows:
//! avoids deep-cloning `FlowMeta` (all `N` children/results) and
//! `WorkflowRecord` as well as full queue/lane/deadline reindexing on the first
//! `N - 1` child completions of a `Wait::All` fan-in.

use wf_application::commands::flow::history::{HistoryEvent, HistoryKind, LastLists};
use wf_domain::history::EventKind;
use wf_domain::workflow;
use wf_types::version::TimestampMillis;

use super::super::super::command::Logged;
use super::super::catalog::catalog_remove_in;
use super::super::tally::Tally;
use super::super::{Entry, Key, ShardState};
use super::{ChildEvent, finish, terminal};

struct NonResolvingPlan {
    matched: usize,
    old_updated: u64,
    final_updated: u64,
    bucket: (u32, u32, u32),
    seq: u64,
}

fn child_event_kind(status: &[u8]) -> EventKind {
    match status {
        b"completed" => EventKind::ChildCompleted,
        b"failed" => EventKind::ChildFailed,
        _ => EventKind::ChildCancelled,
    }
}

fn plan_non_resolving_fanin(entry: &Entry, events: &[ChildEvent]) -> Option<NonResolvingPlan> {
    if terminal(entry.record.state()) || entry.record.lease().is_some() {
        return None;
    }
    let meta = entry.meta.as_deref()?;
    if meta.child_groups.len() > 8 {
        return None;
    }
    let mut extra = [0_u64; 8];
    let mut matched = 0_usize;
    let old_updated = entry.record.updated_at().get();
    let mut final_updated = old_updated;
    for (idx, event) in events.iter().enumerate() {
        let Some((group_idx, group)) = meta
            .child_groups
            .values()
            .enumerate()
            .find(|(_, group)| group.waits_for(&event.child))
        else {
            continue;
        };
        if events
            .get(..idx)
            .is_some_and(|prev| prev.iter().any(|p| p.child == event.child))
        {
            return None;
        }
        let slot = extra.get_mut(group_idx)?;
        *slot = slot.saturating_add(1);
        if group.would_resolve_after(&event.status, *slot) {
            return None;
        }
        matched = matched.saturating_add(1);
        final_updated = final_updated.max(event.now);
    }
    let add = u64::try_from(matched).ok()?;
    entry.record.version().checked_add(add)?;
    Some(NonResolvingPlan {
        matched,
        old_updated,
        final_updated,
        bucket: (entry.type_id, entry.state_id, entry.part_id),
        seq: entry.sequence,
    })
}

fn apply_non_resolving_events(
    entry: &mut Entry,
    (parent, lists): (&Key, &LastLists),
    events: &[ChildEvent],
    (tally, out): (&mut Tally, &mut Vec<HistoryEvent>),
) {
    let Some(meta) = entry.meta.as_deref_mut() else {
        return;
    };
    for event in events {
        if finish(meta, event).is_none() {
            continue;
        }
        let kind = child_event_kind(&event.status);
        if workflow::touch_in_place(
            &mut entry.record,
            TimestampMillis::new(event.now),
            Some(kind),
        )
        .is_err()
        {
            break;
        }
        let mut history_event =
            HistoryEvent::of(&entry.record, entry.priority, meta, (&parent.0, lists));
        history_event.kind = HistoryKind::Event(kind);
        let recording = tally.recording(meta.history_max_events);
        entry.history.push_clamped(&mut history_event, recording);
        out.push(history_event);
    }
}

impl ShardState {
    pub(super) fn try_child_finished_in_place(
        &mut self,
        parent: &Key,
        events: &[ChildEvent],
        logged: &mut Vec<Logged>,
    ) -> bool {
        let Some(plan) = self.records.hot_key(parent).and_then(|entry| {
            self.policy_indexed_matches(entry)
                .then(|| plan_non_resolving_fanin(entry, events))
                .flatten()
        }) else {
            return false;
        };
        if plan.matched == 0 {
            return true;
        }
        if plan.final_updated != plan.old_updated {
            catalog_remove_in(&mut self.catalog, plan.bucket, (plan.old_updated, plan.seq));
            self.attr_index.remove(plan.seq, plan.old_updated);
        }
        let mut applied = Vec::with_capacity(plan.matched);
        let was = self.hot(parent).map(|entry| self.before(entry));
        if let Some(entry) = self.records.hot_mut_key(parent) {
            let told = (&mut self.tally, &mut applied);
            apply_non_resolving_events(entry, (parent, &self.lists), events, told);
            self.old.note_all(parent, entry, applied.len());
        }
        if plan.final_updated != plan.old_updated {
            self.reinsert_updated_indexes(parent);
        }
        if !applied.is_empty()
            && let Ok(change) = self.after_image_with_events(parent, &applied, was)
        {
            logged.push(change);
        }
        true
    }
}
