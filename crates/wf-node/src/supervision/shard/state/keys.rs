//! Keys on the shard owning their slot (ADR-036): each key's value and
//! optional expiry time, an index of those times for the sweep, and the
//! key-value commands decided over them. Every change is logged as decided
//! and applied the same way live and on replay.

use std::collections::BTreeSet;

use wf_application::commands::flow::Term;
use wf_application::commands::kv::decide::{self, Keys as Lookup};
use wf_application::commands::kv::{Change, Entry, KvCommand};
use wf_application::commands::queue::ServiceError;

use super::super::command::Logged;
use super::{Map, ShardState};

/// A shard's keys and their expiry index.
#[derive(Default)]
pub(crate) struct Keys {
    entries: Map<Vec<u8>, Entry>,
    /// Expiry time and key, for every key that expires.
    expiries: BTreeSet<(u64, Vec<u8>)>,
}

impl Lookup for Keys {
    fn entry(&self, key: &[u8]) -> Option<&Entry> {
        self.entries.get(key)
    }
}

impl Keys {
    /// Applies a logged change.
    pub(crate) fn apply(&mut self, change: &Change) {
        match change {
            Change::Set {
                key,
                value,
                expires_at,
            } => {
                let entry = Entry {
                    value: value.clone(),
                    expires_at: *expires_at,
                };
                let old = self.entries.insert(key.clone(), entry);
                self.reindex(key, old.and_then(|old| old.expires_at), *expires_at);
            }
            Change::Remove { key } => {
                if let Some(old) = self.entries.remove(key) {
                    self.reindex(key, old.expires_at, None);
                }
            }
            Change::Expiry { key, expires_at } => {
                let Some(entry) = self.entries.get_mut(key) else {
                    return;
                };
                let old = std::mem::replace(&mut entry.expires_at, *expires_at);
                self.reindex(key, old, *expires_at);
            }
        }
    }

    fn reindex(&mut self, key: &[u8], old: Option<u64>, new: Option<u64>) {
        if old == new {
            return;
        }
        if let Some(at) = old {
            self.expiries.remove(&(at, key.to_vec()));
        }
        if let Some(at) = new {
            self.expiries.insert((at, key.to_vec()));
        }
    }

    /// Keys whose expiry time has come by `now`, earliest first, at most
    /// `limit`.
    fn expired(&self, now: u64, limit: usize) -> Vec<Vec<u8>> {
        self.expiries
            .iter()
            .take_while(|(at, _)| *at <= now)
            .take(limit)
            .map(|(_, key)| key.clone())
            .collect()
    }

    /// Every key and its entry, expired or not, in no order.
    pub(crate) fn entries(&self) -> impl Iterator<Item = (&Vec<u8>, &Entry)> {
        self.entries.iter()
    }
}

/// A decision's changes as logged: one record, or one group so several are
/// all or nothing.
fn logged(changes: Vec<Change>) -> Vec<Logged> {
    let mut records: Vec<Logged> = changes.into_iter().map(Logged::Key).collect();
    if records.len() > 1 {
        vec![Logged::Group(records)]
    } else {
        records.truncate(1);
        records
    }
}

impl ShardState {
    /// Decides a key-value command at `now` and applies its changes;
    /// returns its reply and the changes to log.
    pub(crate) fn kv(
        &mut self,
        now: u64,
        command: &KvCommand,
    ) -> (Result<Term, ServiceError>, Vec<Logged>) {
        match decide::decide(command, now, &self.keys) {
            Ok(decided) => {
                for change in &decided.changes {
                    self.keys.apply(change);
                }
                (Ok(decided.reply), logged(decided.changes))
            }
            Err(refusal) => (Err(refusal), Vec::new()),
        }
    }

    /// Removes up to `limit` keys whose expiry time has come, as one logged
    /// group, so followers forget them too.
    pub(crate) fn sweep_keys(&mut self, now: u64, limit: usize) -> Vec<Logged> {
        let changes: Vec<Change> = self
            .keys
            .expired(now, limit)
            .into_iter()
            .map(|key| Change::Remove { key })
            .collect();
        for change in &changes {
            self.keys.apply(change);
        }
        logged(changes)
    }

    /// Applies a logged key change.
    pub(super) fn apply_key(&mut self, change: &Change) {
        self.keys.apply(change);
    }

    /// Restores a key from a snapshot image.
    pub(crate) fn restore_key(&mut self, key: Vec<u8>, entry: Entry) {
        self.keys.apply(&Change::Set {
            key,
            value: entry.value,
            expires_at: entry.expires_at,
        });
    }

    /// The shard's keys, for snapshots.
    pub(crate) const fn keys(&self) -> &Keys {
        &self.keys
    }
}

#[cfg(test)]
mod tests;
