//! Removal of terminal records after their retention (ADR-013).
//!
//! A terminal record is removed `retention_ms` after its last change. The
//! shard sweeps due removals into one logged `Expire` change, so replay
//! removes the same records at the same log position. Terminal records get
//! no other logged change, so nothing else depends on when they go.

use wf_domain::workflow::{Outcome, WorkflowStatus};

use super::cold::Slot;
use super::cold::answer::add_release;
use super::key::{KeyHash, KeyRef};
use super::records::Placed;
use super::{Entry, Key, Logged, Parts, ShardState};

fn terminal(entry: &Entry) -> bool {
    ended(entry.record.status())
}

/// Whether a Flow of `status` finished.
pub(super) const fn ended(status: WorkflowStatus) -> bool {
    matches!(
        status,
        WorkflowStatus::Completed | WorkflowStatus::Failed | WorkflowStatus::Cancelled
    )
}

pub(super) fn removal_slot_of(retention_ms: u64, entry: &Entry) -> Option<(u64, u64)> {
    if let Some(until) = entry.meta.as_ref().and_then(|meta| meta.terminal_until) {
        return terminal(entry).then_some((until, entry.sequence));
    }
    terminal(entry).then(|| {
        (
            entry.record.updated_at().get().saturating_add(
                entry
                    .meta
                    .as_ref()
                    .map_or(retention_ms, |meta| meta.retention_ttl_ms),
            ),
            entry.sequence,
        )
    })
}

/// The hash of each key, once.
fn hash_all(keys: &[Parts]) -> Vec<KeyHash> {
    keys.iter()
        .map(|(partition, id)| KeyRef::new(partition, id).hash())
        .collect()
}

impl ShardState {
    /// How long a finished Flow is kept that has no retention of its own.
    pub(crate) const fn retention_ms(&self) -> u64 {
        self.retention_ms
    }

    pub(super) fn removal_slot(&self, entry: &Entry) -> Option<(u64, u64)> {
        removal_slot_of(self.retention_ms, entry)
    }

    pub(super) fn schedule_removal(&mut self, key: &Key, entry: &Entry) {
        if let Some(slot) = self.removal_slot(entry) {
            self.removals.insert(slot, key.clone());
        }
    }

    pub(super) fn unschedule_removal(&mut self, entry: &Entry) {
        if let Some(slot) = self.removal_slot(entry) {
            self.removals.remove(&slot);
        }
    }

    /// Removes up to `max` terminal records whose retention ended by `now`;
    /// returns the change to log, if any.
    pub(crate) fn sweep(&mut self, now: u64, max: usize) -> Option<Logged> {
        if self.removals.first_due().is_none_or(|until| until > now) {
            return None;
        }
        let (max, _) = self.set_aside(now, max);
        // The due list holds each key with its hash: the sweep hashes nothing.
        let (keys, hashes): (Vec<Parts>, Vec<KeyHash>) = self
            .removals
            .due(now)
            .take(max)
            .map(|(_, key)| (key.to_parts(), key.cached_hash()))
            .unzip();
        if keys.is_empty() {
            return None;
        }
        (self.expire_hashed(&keys, &hashes, Some(now)) == Outcome::Changed)
            .then_some(Logged::Expire { now, keys })
    }

    /// Removes every named record, or none when one is missing or not
    /// terminal. `now` is the clock the expiry prunes the stubs that left by
    /// (see `prune_gone`); a replayed expiry has none and prunes nothing.
    pub(super) fn expire(&mut self, keys: &[Parts], now: Option<u64>) -> Outcome {
        let hashes = hash_all(keys);
        self.expire_hashed(keys, &hashes, now)
    }

    /// [`Self::expire`] with each key's hash (`hashes[i]` is `keys[i]`'s): the
    /// tables are probed with it, so no key is hashed again.
    fn expire_hashed(&mut self, keys: &[Parts], hashes: &[KeyHash], now: Option<u64>) -> Outcome {
        let removable = !keys.is_empty()
            && keys.len() == hashes.len()
            && keys.iter().zip(hashes).all(|((partition, id), hash)| {
                match self.records.get(&KeyRef::with_hash(partition, id, *hash)) {
                    Some(Placed::Cold(_)) => true,
                    Some(Placed::Hot(entry) | Placed::Warm(entry)) => terminal(entry),
                    None => false,
                }
            });
        if !removable {
            return Outcome::NotEligible;
        }
        self.expire_verified_hashed(keys, hashes, now);
        Outcome::Changed
    }

    /// Removes `keys` (already verified cold or terminal) using their cached
    /// hashes, batching cold file stub releases into one
    /// [`ColdStore::release_batch`] call, then prunes the stubs that left by
    /// `now` (none for a replayed expiry). Every key goes, as the record the
    /// caller logs names them all: hashes that do not match the keys in
    /// number are computed again rather than the expiry being skipped.
    pub(super) fn expire_verified_hashed(
        &mut self,
        keys: &[Parts],
        hashes: &[KeyHash],
        now: Option<u64>,
    ) {
        self.tally.expired(keys.len());
        let computed;
        let hashes = if keys.len() == hashes.len() {
            hashes
        } else {
            computed = hash_all(keys);
            computed.as_slice()
        };
        let mut releases: Vec<(u64, u64)> = Vec::new();
        let mut removed_hot = false;
        for (key, hash) in keys.iter().zip(hashes) {
            // Values other Flows hold outlive their owner (audit gap G10);
            // the time only matters to shared values, which are not held.
            self.keep_held(0, key);
            let lookup = KeyRef::with_hash(&key.0, &key.1, *hash);
            if self.remove_expired_one(&lookup, &mut releases) {
                removed_hot = true;
            }
            self.release(&lookup);
        }
        if !releases.is_empty() {
            drop(self.cold.store.release_batch(&releases));
        }
        if removed_hot {
            self.records.shrink_hot();
        }
        if let Some(now) = now {
            self.prune_gone(now);
        }
    }

    fn remove_expired_one(&mut self, key: &KeyRef<'_>, releases: &mut Vec<(u64, u64)>) -> bool {
        let Some((stored, slot_id, slot)) = self.records.remove_entry_with_slot(key) else {
            return false;
        };
        match slot {
            Slot::Cold(stub) => {
                self.unindex_stub(&stored, &stub);
                self.unlisted(&stub);
                add_release(releases, stub.file());
                false
            }
            Slot::Warm(entry, stub) => {
                self.unindex(&stored, None, &entry);
                self.unschedule_removal(&entry);
                self.unschedule_deadline(&entry);
                self.removals.remove(&(stub.removal, stub.sequence));
                self.unlisted(&stub);
                add_release(releases, stub.file());
                false
            }
            Slot::Hot(entry) => {
                self.unindex(&stored, slot_id, &entry);
                self.unschedule_removal(&entry);
                self.unschedule_deadline(&entry);
                true
            }
        }
    }
}
