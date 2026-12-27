//! How large a Flow may be (ADR-055).
//!
//! A change is one record of the log, and most changes log their Flow whole:
//! its values, its signal keys, its effects and its child groups again. A
//! record has a limit, and a shard whose change does not fit has done what
//! its log does not hold, so it stops. A command that would make its Flow
//! larger than one record takes is refused before it changes anything, and
//! so is one whose Flows are too large together. A little stays free below
//! the limit for the changes nobody asks for: a claim, a finished child.
//!
//! Most Flows are far from the limit. [`bound`] counts lengths, never less
//! than the record takes, and only past the limit is the Flow written out to
//! see what it takes.

use wf_application::commands::flow::children::ChildGroup;
use wf_application::commands::flow::history::HistoryEvent;
use wf_application::commands::flow::mutate::{Change, Mutation};
use wf_application::commands::flow::record::{FlowMeta, Retained};
use wf_application::commands::queue::ServiceError;
use wf_domain::workflow::WorkflowRecord;

use super::super::image::{self, Kept};
use super::{Entry, Key, ShardState};
pub(super) use bound::named;
use bound::{EACH, awaited, bound, sum, values, values_on_disk};

mod bound;
#[cfg(test)]
mod tests;

/// The part of the limit that stays free: one in this many bytes.
const SPARE: usize = 32;
/// A payload, result or error this short is let in whatever its Flow takes:
/// the bytes that stay free hold it many times.
const SHORT: usize = 4 * 1024;

/// A Flow a command would store: its record, priority and fields.
pub(super) type Stored<'a> = (&'a WorkflowRecord, u8, Option<&'a FlowMeta>);

/// Whether what a finished Flow has on disk already, or sends there by itself
/// (the values it replaced, its payload, result and error), is too large to
/// go there again in one image of the whole Flow (ADR-016): it then stays in
/// memory as a running Flow does, with the places of those values.
pub(super) fn oversized(entry: &Entry, largest: usize) -> bool {
    let kept = entry.meta.as_deref().map_or(0, |meta| {
        sum(meta.retained.values().map(|version| match version {
            Retained::Bytes(bytes) => bytes.len(),
            Retained::Stored(stored) => usize::try_from(stored.length).unwrap_or(usize::MAX),
        }))
    });
    kept.saturating_add(values(&entry.record)) > largest
}

/// Whether `mutation` can make its Flow much larger. One that cannot is never
/// refused for its Flow's size, so a Flow at the limit still goes on and
/// finishes: what it replaces does not add up, as named values do.
pub(super) fn grows(mutation: &Mutation) -> bool {
    let [first, second] = match &mutation.change {
        Change::Transition { payload, .. } | Change::StepContinue { payload, .. } => {
            [payload.as_ref(), None]
        }
        Change::Retry { payload, error, .. } | Change::Fail { payload, error, .. } => {
            [payload.as_ref(), error.as_ref()]
        }
        Change::Complete {
            payload, result, ..
        } => [payload.as_ref(), result.as_ref()],
        Change::Cancel { reason, .. } | Change::Release { reason, .. } => [reason.as_ref(), None],
        Change::ExtendLease { .. } => [None, None],
    };
    let replaced = [first, second].map(|value| value.map_or(0, Vec::len));
    sum(replaced) > SHORT || !mutation.values.is_empty() || !mutation.value_refs.is_empty()
}

fn too_large(size: usize, most: usize) -> ServiceError {
    ServiceError::rejected(format!(
        "ERR flow is too large: it would take {size} bytes and may take at most {most}"
    ))
}

impl ShardState {
    /// Keeps every Flow a command changes small enough for an append of
    /// `bytes`, the most one takes.
    pub(crate) fn keep_within(&mut self, bytes: usize) {
        let spare = bytes.checked_div(SPARE).unwrap_or(0);
        self.largest = bytes.saturating_sub(spare);
    }

    /// The record of a change to `flow` that appends `events`, written out: its
    /// bytes, framed.
    fn logged(&self, key: &Key, flow: Stored<'_>, events: &[HistoryEvent]) -> Option<usize> {
        let (record, priority, meta) = flow;
        let made;
        let events = if let ([], Some(meta)) = (events, meta) {
            made = [HistoryEvent::of(record, priority, meta, &key.0)];
            &made
        } else {
            events
        };
        let parts = (record, meta, Some(events));
        let kept = Kept::Unlogged(self.cold_store());
        let image = image::encode_one(&key.0, &key.1, priority, parts, kept)?;
        // The record's tag and lengths, and its partition once more.
        Some(sum([image.len(), key.0.name().len(), 16]))
    }

    /// What `flow` takes of the limit once it is stored with `events`: its
    /// record, its values on disk and what its running children will add.
    fn takes(&self, key: &Key, flow: Stored<'_>, events: &[HistoryEvent]) -> Option<usize> {
        let (record, _, meta) = flow;
        let awaited = meta.map_or(0, |meta| sum(meta.child_groups.values().map(awaited)));
        let logged = self.logged(key, flow, events)?;
        Some(sum([logged, values_on_disk(record, meta), awaited]))
    }

    /// The bytes a change to `flow` takes: at most this many while within
    /// the limit, and exactly when that is not sure.
    fn measured(
        &self,
        key: &Key,
        flow: Stored<'_>,
        events: &[HistoryEvent],
    ) -> Result<usize, ServiceError> {
        let bound = bound(key, flow, events.len());
        if bound <= self.largest {
            return Ok(bound);
        }
        self.takes(key, flow, events)
            .ok_or(ServiceError::Unavailable)
    }

    /// Whether `flow`, which a command is about to store under `key` with
    /// `events`, fits a record.
    ///
    /// # Errors
    /// It does not, or what it takes cannot be told.
    pub(super) fn fits(
        &self,
        key: &Key,
        flow: Stored<'_>,
        events: &[HistoryEvent],
    ) -> Result<(), ServiceError> {
        // A replayed change was let in when it was made.
        if !self.live {
            return Ok(());
        }
        let size = self.measured(key, flow, events)?;
        if size > self.largest {
            return Err(too_large(size, self.largest));
        }
        Ok(())
    }

    /// Whether the Flow in `entry` fits a record with `more` bytes, as
    /// [`Self::fits`] says it.
    ///
    /// # Errors
    /// It does not, or what it takes cannot be told.
    pub(super) fn fits_with(
        &self,
        key: &Key,
        entry: &Entry,
        more: usize,
    ) -> Result<(), ServiceError> {
        let flow = (&entry.record, entry.priority, entry.meta.as_deref());
        if !self.live || bound(key, flow, 1).saturating_add(more) <= self.largest {
            return Ok(());
        }
        let size = self
            .takes(key, flow, &[])
            .ok_or(ServiceError::Unavailable)?
            .saturating_add(more);
        if size > self.largest {
            return Err(too_large(size, self.largest));
        }
        Ok(())
    }

    /// How many finished children one change to `parent` may record: each adds
    /// an event with the parent's labels and value references, and together
    /// they take no more than half of what stays free.
    pub(super) fn events_at_once(&self, parent: &Key) -> usize {
        let event = self.hot(parent).and_then(|entry| {
            let meta = entry.meta.as_deref()?;
            let event = HistoryEvent::of(&entry.record, entry.priority, meta, &parent.0);
            let extras = event.extras.iter().flatten().map(Vec::len);
            Some(sum(extras.chain([EACH >> 1])))
        });
        let free = self.largest.checked_div(SPARE).unwrap_or(0) >> 1;
        event
            .and_then(|event| free.checked_div(event))
            .unwrap_or(usize::MAX)
            .max(1)
    }

    /// Whether a parent fits a record with the group it spawns, also once the
    /// children have ended, and whether it fits one now with the new Flows in
    /// `children`: a spawn is one change.
    ///
    /// # Errors
    /// They do not, or what they take cannot be told.
    pub(super) fn fits_spawn<'a>(
        &self,
        parent: &Key,
        (id, group): (&[u8], &ChildGroup),
        children: impl Iterator<Item = (&'a Key, Stored<'a>)> + Clone,
    ) -> Result<(), ServiceError> {
        let entry = self.hot(parent).ok_or(ServiceError::Unavailable)?;
        let meta = entry.meta.as_deref();
        let alone = bound(parent, (&entry.record, entry.priority, meta), 1);
        let bounds = children.clone().map(|(key, child)| bound(key, child, 1));
        let sure = sum(bounds.chain([alone, bound::group(group)]));
        if !self.live || sure <= self.largest {
            return Ok(());
        }
        let mut meta = meta.cloned().unwrap_or_default();
        meta.child_groups.insert(id.to_vec(), group.clone());
        let flow = (&entry.record, entry.priority, Some(&meta));
        self.fits(parent, flow, &[])?;
        let unknown = ServiceError::Unavailable;
        let mut size = self.logged(parent, flow, &[]).ok_or(unknown.clone())?;
        for (key, child) in children {
            let child = self.logged(key, child, &[]).ok_or(unknown.clone())?;
            size = size.saturating_add(child);
            self.fit_together(size)?;
        }
        Ok(())
    }

    /// Whether the Flows of one command fit one record when they take `size`
    /// bytes, or more.
    ///
    /// # Errors
    /// They do not.
    pub(super) fn fit_together(&self, size: usize) -> Result<(), ServiceError> {
        if self.live && size > self.largest {
            return Err(ServiceError::rejected(format!(
                "ERR flow command is too large: its Flows would take more than the {} bytes they may take together",
                self.largest
            )));
        }
        Ok(())
    }
}
