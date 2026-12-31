//! A store in memory that can be told to fail and to wait.

use std::collections::BTreeMap;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use wf_ports::archive::{PackStore, Part, StoreError};

/// How it is to answer, and what it was asked.
#[derive(Default)]
struct Told {
    /// Every call fails.
    down: bool,
    /// A write of a name that ends so waits.
    held: Option<&'static str>,
    /// How many writes waited.
    waited: usize,
    closed: bool,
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
        self.told().down = down;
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
        if told.down || told.closed {
            return Err(down());
        }
        self.objects().insert(name.to_owned(), bytes);
        Ok(())
    }

    fn read(&self, parts: &[Part], _limit: Duration) -> Vec<Result<Vec<u8>, StoreError>> {
        let told = self.told();
        let objects = self.objects();
        parts
            .iter()
            .map(|part| {
                if told.down || told.closed {
                    return Err(down());
                }
                let object = objects.get(&part.name).ok_or(StoreError::Missing)?;
                let Some(range) = &part.range else {
                    return Ok(object.clone());
                };
                let at = usize::try_from(range.start)
                    .ok()
                    .zip(usize::try_from(range.end).ok());
                let bytes = at.and_then(|(start, end)| object.get(start..end));
                bytes
                    .map(<[u8]>::to_vec)
                    .ok_or_else(|| StoreError::Failed("no such part".to_owned()))
            })
            .collect()
    }

    fn delete(&self, name: &str) -> Result<(), StoreError> {
        let told = self.told();
        if told.down || told.closed {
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
