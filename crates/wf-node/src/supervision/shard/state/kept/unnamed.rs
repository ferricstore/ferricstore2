//! Freeing the old values of a running Flow that nothing names (ADR-069).
//!
//! An old value stays while an event of its Flow's history names it, while the
//! Flow has it attached to itself, and while another Flow holds it. What a
//! rewind brings back is what an event names, so it is there for each event
//! there is. The rest is freed once the history is full.
//!
//! A change notes its Flow ([`Old`]), and the shard looks through it at the end
//! of the round: by then the Flows of the round hold what they were given.
//! Only the node that decides changes does it. Who applies a log frees what it
//! says and no more: an older release kept every value, and may have given one
//! to a Flow further on.
//!
//! The leader of a group logs what it freed ([`Logged::Unnamed`]), once every
//! member reads that ([`OLD_VALUES`]). A node of its own logs nothing, so an
//! older release can take its data back; what it freed is there again while it
//! reads its log, and gone when it is done.

use std::collections::BTreeSet;

use wf_application::commands::flow::keys;
use wf_application::commands::flow::record::{FlowMeta, RETAINED_NAMED, RetainedKey, Unnamed};
use wf_application::commands::queue::ServiceError;
use wf_consensus::group::OLD_VALUES;
use wf_domain::workflow::Outcome;

use super::super::super::command::{Logged, RoundLog};
use super::super::cold::pace::Pace;
use super::super::{Entry, Key, ShardState, flow_key};

/// A full history is read once in about this part of its events, or of the
/// values its lists have when these are more: what one change pays for is about
/// so many of them, however long the history or a list is.
const PART: u64 = 8;

/// About the most bytes that one record of freed values takes in the log.
const RECORD: usize = 256 * 1024;

/// Whether a look through `read` events or values comes at `version`: at one in
/// so many. Which ones follows no rhythm, since a Flow's changes may have one.
pub(in super::super) fn due(version: u64, read: u64) -> bool {
    let mixed = version.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32;
    mixed.checked_rem(read.div_ceil(PART)) == Some(0)
}

/// Whether events of `entry` are gone. Before that each value is named, and a
/// name's next version may be that of one that was freed (`next_named_version`).
fn full(entry: &Entry, meta: &FlowMeta) -> bool {
    let cap = meta.history_max_events.max(1);
    u64::from(entry.history.len()) >= cap && entry.record.version() >= cap
}

/// Whether to look through `entry` after a change that made its last `versions`.
fn looks(entry: &Entry, versions: usize) -> bool {
    let meta = entry.meta.as_deref();
    let Some(meta) = meta.filter(|meta| !meta.retained.is_empty() && full(entry, meta)) else {
        return false;
    };
    let listed = meta.values.len().saturating_add(meta.value_refs.len());
    let read = u64::try_from(listed).unwrap_or(u64::MAX);
    let read = read.max(meta.history_max_events).max(1);
    let versions = u64::try_from(versions).unwrap_or(u64::MAX);
    let last = entry.record.version();
    (0..versions).any(|back| due(last.saturating_sub(back), read))
}

/// The Flows to look through at the end of the round.
#[derive(Default)]
pub(in super::super) struct Old(BTreeSet<Key>);

impl Old {
    /// Notes the Flow `key` after a change of it, if it is time to look.
    #[inline]
    pub(in super::super) fn note(&mut self, key: &Key, entry: &Entry) {
        self.note_all(key, entry, 1);
    }

    /// As [`Self::note`], after a change that made `versions` of them.
    #[inline]
    pub(in super::super) fn note_all(&mut self, key: &Key, entry: &Entry, versions: usize) {
        if looks(entry, versions) {
            self.0.insert(key.clone());
        }
    }

    /// Whether the Flow `key` is noted.
    pub(in super::super) fn notes(&self, key: &Key) -> bool {
        self.0.contains(key)
    }

    /// Takes the note of the Flow `key` back, with the change it was for.
    pub(in super::super) fn forget(&mut self, key: &Key) {
        self.0.remove(key);
    }
}

/// The records that say that the values `gone` of the Flow under `key` went,
/// each of at most `most` bytes, or one value.
fn records(key: &Key, gone: Vec<RetainedKey>, most: usize) -> Vec<Logged> {
    let head = key.0.name().len().saturating_add(key.1.len());
    let most = most.saturating_sub(head.saturating_add(13));
    let mut parts: Vec<Vec<RetainedKey>> = Vec::new();
    let mut room = 0;
    for version in gone {
        let size = version.1.len().saturating_add(13);
        match parts.last_mut() {
            Some(part) if size <= room => part.push(version),
            _ => {
                parts.push(vec![version]);
                room = most;
            }
        }
        room = room.saturating_sub(size);
    }
    let record = |versions| Logged::Unnamed {
        partition: key.0.clone(),
        id: key.1.to_vec(),
        versions,
    };
    parts.into_iter().map(record).collect()
}

/// Takes the old values `gone` from `entry`.
fn lose(entry: &mut Entry, gone: &[RetainedKey]) {
    let Some(meta) = entry.meta.as_deref_mut() else {
        return;
    };
    for version in gone {
        meta.retained.remove(version);
    }
}

/// The reference of an old value of the Flow under `key`.
fn reference(key: &Key, (kind, name, version): &RetainedKey) -> Vec<u8> {
    if *kind == RETAINED_NAMED {
        keys::named_value_ref(&key.0, &key.1, name, *version)
    } else {
        keys::value_ref(&key.0, char::from(*kind), &key.1, *version)
    }
}

impl ShardState {
    /// Frees the old values that nothing names of the Flows that the round
    /// changed, which `log` is told in a group. Without a log this node decided
    /// none of it.
    pub(crate) fn free_old_values(&mut self, log: Option<&mut RoundLog>) {
        if self.old.0.is_empty() {
            return;
        }
        let noted = std::mem::take(&mut self.old.0);
        let Some(log) = log.filter(|_| self.active_level() >= OLD_VALUES) else {
            return;
        };
        for key in noted {
            let gone = self.free_unnamed(&key);
            if !self.level.active.is_alone() {
                log.extend(records(&key, gone, RECORD.min(self.largest)));
            }
        }
    }

    /// Frees again what a node of its own had freed, once it has read its log.
    /// Flows that finished may be on disk by then, and go back there.
    pub(in super::super) fn free_after_replay(&mut self) {
        let noted = std::mem::take(&mut self.old.0);
        if !self.level.active.is_alone() {
            return;
        }
        let mut pace = Pace::new();
        for key in noted {
            let stub = self.records.stub(&key);
            let read = stub.and_then(|stub| usize::try_from(stub.length).ok());
            self.free_unnamed(&key);
            self.cool_install(&mut pace, read.unwrap_or(0));
        }
    }

    /// Frees what the leader freed, as its record `logged` says.
    ///
    /// # Errors
    /// It is not such a record, or the Flow is not there.
    pub(in super::super) fn drop_unnamed(
        &mut self,
        logged: &Logged,
    ) -> Result<Outcome, ServiceError> {
        let Logged::Unnamed {
            partition,
            id,
            versions,
        } = logged
        else {
            return Err(ServiceError::Unavailable);
        };
        let key = flow_key(partition.clone(), id.clone());
        if !self.records.contains_key(&key) {
            return Err(ServiceError::Unavailable);
        }
        self.free(&key, versions);
        Ok(Outcome::Changed)
    }

    /// Frees the old values of the Flow under `key` that nothing names: which.
    fn free_unnamed(&mut self, key: &Key) -> Vec<RetainedKey> {
        let gone = self.unnamed(key).unwrap_or_default();
        self.free(key, &gone);
        gone
    }

    fn free(&mut self, key: &Key, gone: &[RetainedKey]) {
        if gone.is_empty() {
            return;
        }
        if let Some(entry) = self.records.hot_mut_key(key) {
            lose(entry, gone);
        } else if self.warm(key).is_ok()
            && let Some(mut entry) = self.take_entry(key)
        {
            // It finished and is on disk: it goes there anew without them. One
            // that cannot be read, which the node's log says, keeps them.
            lose(&mut entry, gone);
            self.insert(key.clone(), entry);
        }
    }

    /// The old values that nothing names of the Flow under `key`. `None` when
    /// it has no such fields or not all its events yet, or when an event cannot
    /// be read: it may name any.
    fn unnamed(&self, key: &Key) -> Option<Vec<RetainedKey>> {
        let entry = self.seen(key)?;
        let meta = entry.meta.as_deref()?;
        if !full(&entry, meta) {
            return None;
        }
        let mut unnamed = Unnamed::of(meta, &key.0, &key.1);
        entry.history.name(&mut unnamed)?;
        let held = self.held.of(key);
        let free = |version: &RetainedKey| !held || !self.held.is_held(&reference(key, version));
        Some(unnamed.left().filter(free).collect())
    }
}
