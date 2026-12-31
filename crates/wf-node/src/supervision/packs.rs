//! The packs of the archive as the whole node sees them (ADR-068): shard 0 has
//! a record of each and shows every change of one here, on a leader and on
//! followers alike.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError, RwLock};

use wf_application::commands::flow::archive::pack::{Pack, Stored, Totals};

/// Every pack by its name, a version 7 UUID, so the oldest first.
#[derive(Default)]
pub(crate) struct Packs {
    packs: RwLock<BTreeMap<String, Arc<Pack>>>,
    /// Whether the policy of some type names a class.
    wanted: AtomicBool,
}

/// The pack kept as `value`; one of a form this release cannot read is said in
/// the log and left out.
fn read(name: &str, value: &[u8]) -> Option<Arc<Pack>> {
    let pack = Pack::decode(value);
    if pack.is_none() {
        tracing::error!("the archive's pack {name} is kept in a form this release cannot read");
    }
    pack.map(Arc::new)
}

/// What the names of a pack begin with, whatever it was called as it was written
/// again: the time in them, which no two others share.
fn time(name: &str) -> Option<&str> {
    name.get(..13)
}

/// The pack of this time, under every name it has.
fn packs_of<'a>(
    packs: &'a BTreeMap<String, Arc<Pack>>,
    time: &'a str,
) -> impl Iterator<Item = &'a Arc<Pack>> {
    let from = packs.range::<str, _>((Bound::Included(time), Bound::Unbounded));
    let again = from.take_while(move |(name, _)| name.starts_with(time));
    again.map(|(_, pack)| pack)
}

impl Packs {
    /// Shows the pack kept as `value` under `name`, or that it is gone.
    pub(crate) fn show(&self, name: &[u8], value: Option<&[u8]>) {
        let name = String::from_utf8_lossy(name).into_owned();
        let pack = value.and_then(|value| read(&name, value));
        let mut packs = self.packs.write().unwrap_or_else(PoisonError::into_inner);
        match pack {
            Some(pack) => packs.insert(name, pack),
            None => packs.remove(&name),
        };
    }

    /// Shows these and no others.
    pub(crate) fn replace<'a>(&self, packs: impl Iterator<Item = (&'a [u8], &'a [u8])>) {
        let packs = packs.filter_map(|(name, value)| {
            let name = String::from_utf8_lossy(name).into_owned();
            let pack = read(&name, value)?;
            Some((name, pack))
        });
        let packs = packs.collect();
        *self.packs.write().unwrap_or_else(PoisonError::into_inner) = packs;
    }

    /// Whether the policy of some type names a class.
    pub(crate) fn want(&self, wanted: bool) {
        self.wanted.store(wanted, Ordering::Relaxed);
    }

    pub(crate) fn wanted(&self) -> bool {
        self.wanted.load(Ordering::Relaxed)
    }

    /// The name of the last pack.
    pub(crate) fn last(&self) -> Option<String> {
        let packs = self.packs.read().unwrap_or_else(PoisonError::into_inner);
        packs.last_key_value().map(|(name, _)| name.clone())
    }

    /// Whether pack `name` is stored, under this name.
    pub(crate) fn is_stored(&self, name: &str) -> bool {
        let packs = self.packs.read().unwrap_or_else(PoisonError::into_inner);
        packs.get(name).is_some_and(|pack| pack.stored.is_some())
    }

    /// Whether pack `name` is stored and of `class`, or was written again.
    pub(crate) fn has(&self, name: &[u8], class: &str) -> bool {
        let packs = self.packs.read().unwrap_or_else(PoisonError::into_inner);
        let Some(time) = std::str::from_utf8(name).ok().and_then(time) else {
            return false;
        };
        let mut again = packs_of(&packs, time);
        again.any(|pack| pack.stored.is_some() && pack.class == class)
    }

    /// The stored packs that are `wanted`, the newest first. Of one that was
    /// written again only what it is now is there, also when the old one is not
    /// given up yet.
    pub(crate) fn stored(
        &self,
        wanted: impl Fn(&str, &Stored) -> bool,
    ) -> Vec<(String, Arc<Pack>)> {
        let packs = self.packs.read().unwrap_or_else(PoisonError::into_inner);
        let stored = packs.iter().rev().filter(|(name, pack)| {
            let stored = pack.stored.as_ref();
            stored.is_some_and(|stored| wanted(name, stored))
        });
        let stored = stored.map(|(name, pack)| (name.clone(), Arc::clone(pack)));
        let mut stored: Vec<_> = stored.collect();
        // What it is now has the name before the one it had.
        stored.dedup_by(|next, last| {
            let again = time(&next.0).is_some() && time(&next.0) == time(&last.0);
            if again {
                std::mem::swap(next, last);
            }
            again
        });
        stored
    }

    /// The packs that were begun and are not stored, the oldest first.
    pub(crate) fn begun(&self) -> Vec<(String, Arc<Pack>)> {
        let packs = self.packs.read().unwrap_or_else(PoisonError::into_inner);
        let begun = packs.iter().filter(|(_, pack)| pack.stored.is_none());
        begun
            .map(|(name, pack)| (name.clone(), Arc::clone(pack)))
            .collect()
    }

    /// What the packs of each class come to.
    pub(crate) fn totals(&self) -> BTreeMap<String, Totals> {
        let packs = self.packs.read().unwrap_or_else(PoisonError::into_inner);
        let mut totals: BTreeMap<String, Totals> = BTreeMap::new();
        for pack in packs.values() {
            totals.entry(pack.class.clone()).or_default().add(pack);
        }
        totals
    }
}

#[cfg(test)]
mod tests;
