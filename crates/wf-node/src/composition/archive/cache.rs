//! What was read of packs once (ADR-068, decision 11): their filters and their
//! indexes, those that were asked for last, and which of them are gone.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use wf_archive::pack::{Filter, Index};

/// How much of each is kept. They are apart, so that a list, which reads the
/// index of every pack, takes no filter away.
const MOST: usize = 32 * 1024 * 1024;

/// What one takes beside itself.
const BESIDE: usize = 256;

/// How long a pack that is gone is not asked for: a rule of the bucket deleted
/// it, or somebody who may put it back.
const GONE: Duration = Duration::from_mins(10);

/// How long one is told before it is read again: a rule of the bucket may have
/// deleted it, and a list needs nothing but the index.
const AGE: Duration = Duration::from_hours(1);

#[cfg(test)]
mod tests;

/// One of them.
struct Kept<T> {
    what: Arc<T>,
    weight: usize,
    read: Instant,
    /// When it was asked for last, as a number that only grows.
    asked: u64,
}

/// Those of one kind, by the names of their packs.
pub(super) struct Shelf<T> {
    kept: BTreeMap<String, Kept<T>>,
    /// The names in the order they were asked for.
    order: BTreeMap<u64, String>,
    weight: usize,
    most: usize,
    turn: u64,
}

impl<T> Shelf<T> {
    const fn new(most: usize) -> Self {
        Self {
            kept: BTreeMap::new(),
            order: BTreeMap::new(),
            weight: 0,
            most,
            turn: 0,
        }
    }

    /// The one of pack `name`, which is now the one asked for last.
    fn get(&mut self, name: &str, now: Instant) -> Option<Arc<T>> {
        let read = self.kept.get(name)?.read;
        if now.saturating_duration_since(read) >= AGE {
            self.take(name);
        }
        let kept = self.kept.get_mut(name)?;
        self.turn = self.turn.saturating_add(1);
        if let Some(name) = self.order.remove(&kept.asked) {
            self.order.insert(self.turn, name);
        }
        kept.asked = self.turn;
        Some(Arc::clone(&kept.what))
    }

    fn take(&mut self, name: &str) {
        if let Some(kept) = self.kept.remove(name) {
            self.order.remove(&kept.asked);
            self.weight = self.weight.saturating_sub(kept.weight);
        }
    }

    /// Keeps `what`, and lets those go that nobody asked for the longest.
    pub(super) fn put(&mut self, name: &str, (what, weight): (&Arc<T>, usize), now: Instant) {
        self.take(name);
        let weight = weight.saturating_add(BESIDE);
        if weight > self.most {
            return;
        }
        while self.weight.saturating_add(weight) > self.most {
            let Some((_, oldest)) = self.order.pop_first() else {
                break;
            };
            self.take(&oldest);
        }
        self.turn = self.turn.saturating_add(1);
        self.weight = self.weight.saturating_add(weight);
        self.order.insert(self.turn, name.to_owned());
        let kept = Kept {
            what: Arc::clone(what),
            weight,
            read: now,
            asked: self.turn,
        };
        self.kept.insert(name.to_owned(), kept);
    }
}

/// What is known of a pack without a look at the store.
pub(super) enum Known<T> {
    Here(Arc<T>),
    /// It is gone, which was seen then.
    Gone(Instant),
}

/// Everything that is kept.
pub(super) struct Cache {
    pub(super) filters: Shelf<Filter>,
    pub(super) indexes: Shelf<Index>,
    /// The packs whose index is gone, and when that was seen.
    gone: BTreeMap<String, Instant>,
    /// The same in the order they were seen.
    seen: VecDeque<(Instant, String)>,
}

impl Default for Cache {
    fn default() -> Self {
        Self {
            filters: Shelf::new(MOST),
            indexes: Shelf::new(MOST),
            gone: BTreeMap::new(),
            seen: VecDeque::new(),
        }
    }
}

impl Cache {
    /// What is known of pack `name` on the shelf `of`.
    pub(super) fn known<T>(
        &mut self,
        of: impl FnOnce(&mut Self) -> &mut Shelf<T>,
        name: &str,
        now: Instant,
    ) -> Option<Known<T>> {
        if let Some(seen) = self.gone.get(name) {
            if now.saturating_duration_since(*seen) < GONE {
                return Some(Known::Gone(*seen));
            }
            self.gone.remove(name);
        }
        of(self).get(name, now).map(Known::Here)
    }

    /// Notes that pack `name` has no index any more, and remembers no longer
    /// those of which that was noted long ago.
    pub(super) fn gone(&mut self, name: &str, now: Instant) {
        self.forget(name);
        self.gone.insert(name.to_owned(), now);
        self.seen.push_back((now, name.to_owned()));
        while let Some((seen, name)) = self
            .seen
            .pop_front_if(|(seen, _)| now.saturating_duration_since(*seen) >= GONE)
        {
            if self.gone.get(&name) == Some(&seen) {
                self.gone.remove(&name);
            }
        }
    }

    /// Lets go what was read of pack `name`, so that it is asked for again.
    pub(super) fn forget(&mut self, name: &str) {
        self.filters.take(name);
        self.indexes.take(name);
    }
}
