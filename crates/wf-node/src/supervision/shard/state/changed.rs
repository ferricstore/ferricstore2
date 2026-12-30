//! What a change writes of a Flow (ADR-059).
//!
//! The log takes a changed Flow as it is after the change, but for what the
//! change left as it was. A payload, result or error it left is named and not
//! written again, in a form every member reads. A Flow whose maps hold much is
//! written, from format level [`LISTS`] on, as what differs from before.
//!
//! What a Flow was is moved out of it by the write that replaces it, so
//! knowing costs no copy; a change made in place keeps a copy of the fields,
//! whose maps are shared with the Flow's. Whoever logs a change passes what
//! the same write gave: nothing may change the Flow unlogged in between.

use wf_application::commands::flow::history::HistoryEvent;
use wf_application::commands::flow::record::{DEFAULT_HISTORY_MAX_EVENTS, FlowMeta};
use wf_application::commands::queue::{Partition, ServiceError};
use wf_consensus::group::LISTS;
use wf_domain::workflow::WorkflowRecord;

use super::super::command::Logged;
use super::super::image::{self, Current, Kept, Since, maps_weigh};
use super::{Entry, Key, ShardState};

#[cfg(test)]
mod tests;

/// The least that is worth saying of a Flow only what changed: below, its
/// fields take about as little whole, and a node on its own whose Flows carry
/// no more can go back to a release that does not read level [`LISTS`].
const WORTH_TELLING: usize = 1_024;

/// A Flow as it was before a change.
pub(super) struct Was {
    version: u64,
    /// `None` when the change was in place and left the Flow's payload,
    /// result and error.
    record: Option<WorkflowRecord>,
    meta: Option<Box<FlowMeta>>,
}

impl Was {
    /// What a write replaced.
    pub(super) const fn replaced(record: WorkflowRecord, meta: Option<Box<FlowMeta>>) -> Self {
        Self {
            version: record.version(),
            record: Some(record),
            meta,
        }
    }

    /// The Flow's fields, when they were kept.
    pub(super) fn fields(&self) -> Option<&FlowMeta> {
        self.meta.as_deref()
    }
}

/// The newest `events` a history of `meta` keeps.
fn kept<'a>(events: &'a [HistoryEvent], meta: Option<&FlowMeta>) -> &'a [HistoryEvent] {
    let cap = meta.map_or(DEFAULT_HISTORY_MAX_EVENTS, |meta| meta.history_max_events);
    let most = usize::try_from(cap.max(1)).unwrap_or(usize::MAX);
    let first = events.len().saturating_sub(most);
    events.get(first..).unwrap_or(events)
}

impl ShardState {
    /// Reads the image of a logged change; what the change left as it was is
    /// taken from the Flow as this shard has it.
    pub(super) fn read_change(&self, image: &[u8]) -> Option<image::Restored> {
        let find = |key: (&Partition, &[u8])| self.current(key);
        image::decode_one_with(image, Some(&Current::new(&find, &self.lists)))
    }

    /// Whether a change of a Flow that had these fields may say only what
    /// changed.
    fn tells_changes(&self, was: &FlowMeta) -> bool {
        self.active_level() >= LISTS && maps_weigh(was) >= WORTH_TELLING
    }

    /// The Flow in `entry` before a change in place that leaves its payload,
    /// result and error.
    pub(super) fn before(&self, entry: &Entry) -> Was {
        let meta = entry.meta.as_deref();
        Was {
            version: entry.record.version(),
            record: None,
            meta: meta
                .filter(|meta| self.tells_changes(meta))
                .map(|meta| Box::new(meta.clone())),
        }
    }

    /// The stored Flow under `key` as its log takes it after a change from
    /// `was`: whole when that is not known.
    pub(super) fn after_image(
        &mut self,
        key: &Key,
        was: Option<Was>,
    ) -> Result<Logged, ServiceError> {
        self.after_image_events(key, 1, was)
    }

    /// The after-image of `key` carrying the `count` events its change
    /// appended and the value versions it kept, so replay keeps what the
    /// record alone does not show; those versions are logged from now on.
    pub(super) fn after_image_events(
        &mut self,
        key: &Key,
        count: usize,
        was: Option<Was>,
    ) -> Result<Logged, ServiceError> {
        let entry = self.hot(key).ok_or(ServiceError::Unavailable)?;
        let latest = if count == 1 {
            entry.history.last().into_iter().collect()
        } else {
            entry.history.last_n(count)
        };
        self.after_image_with_events(key, &latest, was)
    }

    /// Encodes the after-image of `key` using the caller's already-constructed
    /// `latest` history events (trimmed to `history_max_events`), avoiding a
    /// full encode-then-redecode roundtrip.
    pub(super) fn after_image_with_events(
        &mut self,
        key: &Key,
        latest: &[HistoryEvent],
        was: Option<Was>,
    ) -> Result<Logged, ServiceError> {
        let (image, tells) = self
            .encode_change(key, latest, was.as_ref())
            .ok_or(ServiceError::Unavailable)?;
        drop(was);
        if tells {
            self.writes_at(LISTS);
        }
        let mut kept_new = false;
        if let Some(meta) = self
            .hot_mut(key)
            .and_then(|entry| entry.meta.as_deref_mut())
        {
            kept_new = !meta.retained_unlogged.is_empty();
            meta.retained_unlogged.clear();
        }
        if kept_new {
            // It may now keep more than the budget in memory (phase D).
            self.kept_new(key);
        }
        Ok(Logged::Put {
            partition: key.0.clone(),
            image,
        })
    }

    /// The image of the Flow under `key` after a change from `was`, and
    /// whether it says only what changed of its fields.
    fn encode_change(
        &self,
        key: &Key,
        latest: &[HistoryEvent],
        was: Option<&Was>,
    ) -> Option<(Vec<u8>, bool)> {
        let entry = self.hot(key)?;
        let meta = entry.meta.as_deref();
        let parts = (&entry.record, meta, Some(kept(latest, meta)));
        let since = was.map(|was| Since {
            version: was.version,
            record: was.record.as_ref(),
            meta: meta
                .and(was.meta.as_deref())
                .filter(|was| self.tells_changes(was)),
            lists: &self.lists,
        });
        let encode = |since| {
            let kept = Kept::Unlogged(self.cold_store(), since);
            image::encode_one(&key.0, &key.1, entry.priority, parts, kept)
        };
        let image = encode(since)?;
        let tells = since.is_some_and(|since| since.meta.is_some());
        if tells && self.keeps_older_form() {
            // Not for a change of about all the Flow holds.
            let whole = meta.map_or(0, maps_weigh);
            if whole < image.len().saturating_add(WORTH_TELLING) {
                let whole = since.map(|since| Since {
                    meta: None,
                    ..since
                });
                return Some((encode(whole)?, false));
            }
        }
        Some((image, tells))
    }
}
