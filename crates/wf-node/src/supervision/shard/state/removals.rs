//! When finished Flows go (ADR-013), and those that stay past that time until
//! the archive has them (ADR-068).

use std::collections::BTreeMap;

use super::Key;
use super::ordered::Ordered;

/// When a finished Flow's retention ends, and its creation sequence, which
/// tells it from others that end then.
pub(crate) type Ends = (u64, u64);

/// The Flows set aside for one class of the archive.
#[derive(Default)]
struct Aside {
    /// Each with the bytes its image takes, as far as known.
    flows: Ordered<Ends, (Key, u32)>,
    bytes: u64,
}

/// What waits for the archive in one class.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Waiting {
    /// How many Flows.
    pub(crate) flows: u64,
    /// What their images take.
    pub(crate) bytes: u64,
    /// When the retention of the first ended.
    pub(crate) since: u64,
}

/// The finished Flows of a shard by the end of their retention, in full chunks
/// (ADR-026). One is due for removal or set aside for the archive, never both.
#[derive(Default)]
pub(super) struct Removals {
    due: Ordered<Ends, Key>,
    /// By class; none is empty.
    aside: BTreeMap<String, Aside>,
}

impl Removals {
    pub(super) fn insert(&mut self, ends: Ends, key: Key) {
        self.due.insert(ends, key);
    }

    /// Takes a Flow out, wherever it is.
    pub(super) fn remove(&mut self, ends: &Ends) {
        if self.due.remove(ends).is_none() && !self.aside.is_empty() {
            self.remove_aside(ends);
        }
    }

    fn remove_aside(&mut self, ends: &Ends) {
        for aside in self.aside.values_mut() {
            if let Some((_, bytes)) = aside.flows.remove(ends) {
                aside.bytes = aside.bytes.saturating_sub(u64::from(bytes));
                break;
            }
        }
        self.aside.retain(|_, aside| !aside.flows.is_empty());
    }

    /// When the first Flow goes that is due for removal.
    pub(super) fn first_due(&self) -> Option<u64> {
        self.due.first_key_value().map(|((ends, _), _)| *ends)
    }

    /// The earliest end of the retention of a Flow that is still there: no stub
    /// from then on may be taken for gone.
    pub(super) fn first(&self) -> Option<u64> {
        let aside = self.aside.values().filter_map(Aside::first);
        self.first_due().into_iter().chain(aside).min()
    }

    /// The Flows due by `now`, the first ones first.
    pub(super) fn due(&self, now: u64) -> impl Iterator<Item = (&Ends, &Key)> {
        self.due.range(..=(now, u64::MAX))
    }

    /// Sets a due Flow aside for `class`; its image takes `bytes`.
    pub(super) fn set_aside(&mut self, ends: Ends, class: &str, bytes: u32) {
        let Some(key) = self.due.remove(&ends) else {
            return;
        };
        if !self.aside.contains_key(class) {
            self.aside.insert(class.to_owned(), Aside::default());
        }
        if let Some(aside) = self.aside.get_mut(class) {
            aside.flows.insert(ends, (key, bytes));
            aside.bytes = aside.bytes.saturating_add(u64::from(bytes));
        }
    }

    /// Notes that the image of a Flow that went to disk takes `bytes` there.
    pub(super) fn on_disk(&mut self, ends: &Ends, bytes: u32) {
        for aside in self.aside.values_mut() {
            let Some((key, before)) = aside.flows.get(ends) else {
                continue;
            };
            let (key, before) = (key.clone(), u64::from(*before));
            aside.flows.replace(ends, (key, bytes));
            let others = aside.bytes.saturating_sub(before);
            aside.bytes = others.saturating_add(u64::from(bytes));
            return;
        }
    }

    /// Makes the Flows set aside for a class due again when `leaves` says so of
    /// their class and key.
    pub(super) fn take_back(&mut self, leaves: impl Fn(&str, &Key) -> bool) {
        let mut back = Vec::new();
        for (class, aside) in &self.aside {
            let flows = aside.flows.iter();
            let leaving = flows.filter(|(_, (key, _))| leaves(class, key));
            back.extend(leaving.map(|(ends, (key, _))| (*ends, key.clone())));
        }
        for (ends, key) in back {
            self.remove_aside(&ends);
            self.due.insert(ends, key);
        }
    }

    /// The Flows set aside for `class` after `after`, the first ones first.
    pub(super) fn aside(
        &self,
        class: &str,
        after: Option<Ends>,
    ) -> impl Iterator<Item = (&Ends, &Key)> {
        let from = after.map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded);
        let flows = self.aside.get(class).map(|aside| &aside.flows);
        flows
            .into_iter()
            .flat_map(move |flows| flows.range((from, std::ops::Bound::Unbounded)))
            .map(|(ends, (key, _))| (ends, key))
    }

    /// What waits for the archive, by class.
    pub(super) fn waiting(&self) -> BTreeMap<String, Waiting> {
        let told = |aside: &Aside| Waiting {
            flows: u64::try_from(aside.flows.len()).unwrap_or(u64::MAX),
            bytes: aside.bytes,
            since: aside.first().unwrap_or(u64::MAX),
        };
        let classes = self.aside.iter();
        classes
            .map(|(class, aside)| (class.clone(), told(aside)))
            .collect()
    }

    /// Fills every chunk but the last, after a restore that added Flows out of
    /// order.
    pub(super) fn pack(&mut self) {
        self.due.pack();
    }

    #[cfg(test)]
    pub(super) const fn len(&self) -> usize {
        self.due.len()
    }
}

impl Aside {
    fn first(&self) -> Option<u64> {
        self.flows.first_key_value().map(|((ends, _), _)| *ends)
    }
}
