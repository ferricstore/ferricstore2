//! A store in memory that can be told to fail and to wait.

use std::collections::BTreeMap;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use wf_ports::archive::{PackStore, Part, StoreError};

/// How it is to answer, and what it was asked.
#[derive(Default)]
struct Told {
    fails: Fails,
    /// A write of a name that ends so waits.
    held: Option<&'static str>,
    /// How many writes waited.
    waited: usize,
    /// Every read waits.
    reads_held: bool,
    /// The next read waits, or one does.
    next: Next,
    /// How many reads wait.
    reading: usize,
    /// What a name that has this in it needs before it is read.
    frozen: Option<String>,
    /// How many objects were asked for.
    asked: usize,
    closed: bool,
}

/// Which calls fail.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Fails {
    #[default]
    None,
    Deletes,
    All,
}

/// How the next read stands.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Next {
    #[default]
    Free,
    /// Whoever comes next waits.
    Waits,
    /// One waits.
    Held,
}

type Objects = BTreeMap<String, Vec<u8>>;

/// A store in memory.
#[derive(Default)]
pub(super) struct Store {
    objects: Arc<Mutex<Objects>>,
    told: Mutex<Told>,
    changed: Condvar,
}

fn down() -> StoreError {
    StoreError::Failed("the store cannot be reached".to_owned())
}

impl Store {
    fn told(&self) -> MutexGuard<'_, Told> {
        self.told.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn objects(&self) -> MutexGuard<'_, Objects> {
        self.objects.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Another with the same objects, for another node.
    pub(super) fn client(&self) -> Self {
        Self {
            objects: Arc::clone(&self.objects),
            ..Self::default()
        }
    }

    /// Whether every call fails from now on.
    pub(super) fn fail(&self, down: bool) {
        self.told().fails = if down { Fails::All } else { Fails::None };
    }

    /// Whether every delete fails from now on.
    pub(super) fn keep(&self, kept: bool) {
        self.told().fails = if kept { Fails::Deletes } else { Fails::None };
    }

    /// Makes writes of names that end with `end` wait; none of them for `None`.
    pub(super) fn hold(&self, end: Option<&'static str>) {
        let mut told = self.told();
        (told.held, told.waited) = (end, 0);
        self.changed.notify_all();
    }

    /// Waits until a write waits; whether one does within 20 seconds.
    pub(super) fn holds(&self) -> bool {
        let told = self.told();
        let wait = Duration::from_secs(20);
        let waited = self
            .changed
            .wait_timeout_while(told, wait, |told| told.waited == 0);
        let (told, timeout) = waited.unwrap_or_else(PoisonError::into_inner);
        drop(told);
        !timeout.timed_out()
    }

    /// Makes every read wait, or none.
    pub(super) fn hold_reads(&self, hold: bool) {
        self.told().reads_held = hold;
        self.changed.notify_all();
    }

    /// Makes the next read wait and no other, or lets the one that waits go on.
    pub(super) fn hold_next(&self, hold: bool) {
        self.told().next = if hold { Next::Waits } else { Next::Free };
        self.changed.notify_all();
    }

    /// Waits until `count` reads wait; whether they do within 20 seconds.
    pub(super) fn reads(&self, count: usize) -> bool {
        let told = self.told();
        let wait = Duration::from_secs(20);
        let waited = self
            .changed
            .wait_timeout_while(told, wait, |told| told.reading < count);
        let (told, timeout) = waited.unwrap_or_else(PoisonError::into_inner);
        drop(told);
        !timeout.timed_out()
    }

    /// Whether objects with `part` in their name have to be thawed.
    pub(super) fn freeze(&self, part: Option<&str>) {
        self.told().frozen = part.map(str::to_owned);
    }

    /// How many objects were asked for so far.
    pub(super) fn asked(&self) -> usize {
        self.told().asked
    }

    /// Changes each object whose name ends with `end`; `None` takes it away.
    pub(super) fn turn(&self, end: &str, turn: impl Fn(Vec<u8>) -> Option<Vec<u8>>) {
        let mut objects = self.objects();
        let all = std::mem::take(&mut *objects);
        objects.extend(all.into_iter().filter_map(|(name, bytes)| {
            let bytes = if name.ends_with(end) {
                turn(bytes)?
            } else {
                bytes
            };
            Some((name, bytes))
        }));
    }

    /// The names of the objects.
    pub(super) fn names(&self) -> Vec<String> {
        self.objects().keys().cloned().collect()
    }

    /// An object.
    pub(super) fn object(&self, name: &str) -> Vec<u8> {
        self.objects().get(name).cloned().unwrap_or_default()
    }

    /// Opens it again after the node that had it closed it.
    pub(super) fn open_again(&self) {
        self.told().closed = false;
    }
}

impl PackStore for Store {
    fn put(&self, name: &str, bytes: Vec<u8>) -> Result<(), StoreError> {
        let mut told = self.told();
        let holds = |told: &Told| told.held.is_some_and(|end| name.ends_with(end)) && !told.closed;
        if holds(&told) {
            told.waited = told.waited.saturating_add(1);
            self.changed.notify_all();
            told = self
                .changed
                .wait_while(told, |told| holds(told))
                .unwrap_or_else(PoisonError::into_inner);
        }
        if told.fails == Fails::All || told.closed {
            return Err(down());
        }
        self.objects().insert(name.to_owned(), bytes);
        Ok(())
    }

    fn read(&self, parts: &[Part], _limit: Duration) -> Vec<Result<Vec<u8>, StoreError>> {
        let mut told = self.told();
        told.asked = told.asked.saturating_add(parts.len());
        told.reading = told.reading.saturating_add(1);
        let next = told.next == Next::Waits;
        if next {
            told.next = Next::Held;
        }
        self.changed.notify_all();
        let mut told = self
            .changed
            .wait_while(told, |told| {
                (told.reads_held || next && told.next == Next::Held) && !told.closed
            })
            .unwrap_or_else(PoisonError::into_inner);
        told.reading = told.reading.saturating_sub(1);
        let objects = self.objects();
        parts
            .iter()
            .map(|part| {
                if told.fails == Fails::All || told.closed {
                    return Err(down());
                }
                if told
                    .frozen
                    .as_ref()
                    .is_some_and(|frozen| part.name.contains(frozen))
                {
                    return Err(StoreError::Frozen);
                }
                let object = objects.get(&part.name).ok_or(StoreError::Missing)?;
                let Some(range) = &part.range else {
                    return Ok(object.clone());
                };
                let at = |at: u64| usize::try_from(at).unwrap_or(usize::MAX);
                let (start, end) = (at(range.start), at(range.end).min(object.len()));
                let bytes = object.get(start..end).filter(|bytes| !bytes.is_empty());
                bytes.map(<[u8]>::to_vec).ok_or(StoreError::Short)
            })
            .collect()
    }

    fn delete(&self, name: &str) -> Result<(), StoreError> {
        let told = self.told();
        if told.fails != Fails::None || told.closed {
            return Err(down());
        }
        self.objects().remove(name);
        Ok(())
    }

    fn close(&self) {
        self.told().closed = true;
        self.changed.notify_all();
    }
}
