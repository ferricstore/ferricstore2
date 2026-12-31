//! The packs of the archive as the whole node sees them (ADR-068): shard 0 has
//! a record of each and shows every change of one here, on a leader and on
//! followers alike.

use std::collections::BTreeMap;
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

    /// Whether pack `name` is stored and of `class`.
    pub(crate) fn has(&self, name: &[u8], class: &str) -> bool {
        let packs = self.packs.read().unwrap_or_else(PoisonError::into_inner);
        let pack = std::str::from_utf8(name)
            .ok()
            .and_then(|name| packs.get(name));
        pack.is_some_and(|pack| pack.stored.is_some() && pack.class == class)
    }

    /// The stored packs that are `wanted`, the newest first.
    pub(crate) fn stored(
        &self,
        wanted: impl Fn(&str, &Stored) -> bool,
    ) -> Vec<(String, Arc<Pack>)> {
        let packs = self.packs.read().unwrap_or_else(PoisonError::into_inner);
        let stored = packs.iter().rev().filter(|(name, pack)| {
            let stored = pack.stored.as_ref();
            stored.is_some_and(|stored| wanted(name, stored))
        });
        stored
            .map(|(name, pack)| (name.clone(), Arc::clone(pack)))
            .collect()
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
