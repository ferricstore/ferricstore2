//! Whether the node is short of memory or of disk (ADR-054): one thread looks
//! at what the process holds and one at what the disk has left, the more often
//! the closer either is to its limit, and they mark what is short. While
//! anything is, the node refuses the requests that start Flows as busy, and
//! goes on with all that finish them. Once its memory is almost all used it
//! refuses what only adds to Flows too (ADR-056).

mod levels;
#[cfg(test)]
mod tests;
mod watcher;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use wf_storage::cold::ColdStore;
use wf_storage::unsynced::Unsynced;
use wf_storage::usage::Resident;

use levels::Levels;
pub(crate) use levels::roomy;

/// How much of its disk a node keeps free.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum KeepFree {
    /// It does not look.
    #[default]
    Nothing,
    /// What it needs to finish the Flows it has.
    AsNeeded,
    /// These bytes.
    Bytes(u64),
}

/// What the node stays within (ADR-054).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Guard {
    /// The memory the process may hold; `None` when it does not look.
    pub memory: Option<u64>,
    /// The disk space it keeps free.
    pub disk: KeepFree,
}

impl Guard {
    /// What a file written in the background may have waiting for the disk:
    /// it counts as memory until it is there (ADR-056).
    pub(crate) fn unsynced(&self) -> Unsynced {
        Unsynced::at_most(levels::unsynced(self.memory))
    }
}

/// What a node can be short of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Resource {
    Memory,
    Disk,
}

impl Resource {
    const fn bit(self) -> u8 {
        match self {
            Self::Memory => 1,
            Self::Disk => 2,
        }
    }
}

/// The bit beside those of [`Resource`] that says memory is almost all used.
const FULL: u8 = 4;

/// What the node is short of now, for every thread to see.
pub(crate) struct Pressure {
    short: AtomicU8,
    /// Whether a snapshot would free some of the disk that is short.
    wants_snapshot: AtomicBool,
    /// The memory the process may hold, when the node looks.
    limit: Option<u64>,
    /// The bytes of big values a shard may have on their way to disk.
    sending: usize,
}

impl Default for Pressure {
    /// That of a node that does not look.
    fn default() -> Self {
        Self::new(&Guard::default(), 1)
    }
}

impl Pressure {
    /// That of a node of `shards` shards that keeps to `guard`, short of
    /// nothing yet.
    pub(crate) fn new(guard: &Guard, shards: u16) -> Self {
        Self {
            short: AtomicU8::new(0),
            wants_snapshot: AtomicBool::new(false),
            limit: guard.memory,
            sending: levels::sending(guard.memory, shards),
        }
    }

    /// The bytes of finished Flows and values a shard may have on their way to
    /// disk before the next one waits (ADR-055): each is held twice until it is
    /// there.
    pub(crate) const fn sending(&self) -> usize {
        self.sending
    }

    /// The memory the process may hold, when the node keeps to it.
    pub(crate) const fn limit(&self) -> Option<u64> {
        self.limit
    }

    /// The memory something that can do with less may take now, in bytes:
    /// half of what is left until the node takes no new Flows, and all it
    /// likes on a node that does not look.
    pub(crate) fn room(&self) -> usize {
        let left = self.limit.and_then(|limit| {
            let held = Resident::open()?.read()?;
            Some(Levels::memory(limit).room(held))
        });
        left.map_or(usize::MAX, |left| {
            usize::try_from(left >> 1).unwrap_or(usize::MAX)
        })
    }

    /// Whether the node takes no new Flows now.
    pub(crate) fn any(&self) -> bool {
        self.short.load(Ordering::Relaxed) != 0
    }

    /// Whether it is short of `resource` now.
    pub(crate) fn short(&self, resource: Resource) -> bool {
        self.short.load(Ordering::Relaxed) & resource.bit() != 0
    }

    /// Whether its memory is almost all used (ADR-056).
    pub(crate) fn full(&self) -> bool {
        self.short.load(Ordering::Relaxed) & FULL != 0
    }

    /// Whether the disk is short and a snapshot would free some of it.
    pub(crate) fn wants_snapshot(&self) -> bool {
        self.wants_snapshot.load(Ordering::Relaxed)
    }

    /// Says whether one would.
    pub(crate) fn want_snapshot(&self, wants: bool) {
        self.wants_snapshot.store(wants, Ordering::Relaxed);
    }

    /// Marks it short of `resource`, or no longer.
    pub(crate) fn mark(&self, resource: Resource, short: bool) {
        self.set(resource.bit(), short);
    }

    /// Marks its memory almost all used, or no longer.
    pub(crate) fn mark_full(&self, full: bool) {
        self.set(FULL, full);
    }

    fn set(&self, bit: u8, on: bool) {
        if on {
            self.short.fetch_or(bit, Ordering::Relaxed);
        } else {
            self.short.fetch_and(!bit, Ordering::Relaxed);
        }
    }
}

/// The threads that look, one for each thing there is to look at; they stop
/// when this is dropped.
pub(crate) struct Watch {
    /// What stops each, and the thread.
    looking: Vec<(Sender<()>, JoinHandle<()>)>,
}

/// Looks at one thing now, and says how long until it is to be again.
type Look = Box<dyn FnMut(Instant) -> Duration + Send>;

impl Watch {
    /// Looks once, so that a node opened short takes no new Flow, and then
    /// on threads of its own; `None` when one does not start. `disk` is where
    /// the node's data is, and its cold files.
    pub(crate) fn start(
        guard: &Guard,
        disk: (&Path, Arc<ColdStore>),
        pressure: &Arc<Pressure>,
    ) -> Option<Self> {
        let new = watcher::New::default();
        let mut looks: Vec<(&'static str, Look)> = Vec::new();
        if let Some(mut memory) = watcher::Memory::new(guard, pressure, &new) {
            memory.look(Instant::now());
            looks.push(("wf-memory", Box::new(move |now| memory.look(now))));
        }
        if let Some(mut disk) = watcher::Disk::new(guard, disk, pressure, &new) {
            disk.look(Instant::now());
            looks.push(("wf-disk", Box::new(move |now| disk.look(now))));
        }
        Self::of(looks)
    }

    /// Goes on with `looks`, each on a thread of its name, so that one that
    /// takes long holds up no other.
    fn of(looks: Vec<(&'static str, Look)>) -> Option<Self> {
        let mut looking = Vec::with_capacity(looks.len());
        for (name, look) in looks {
            let (stop, stopped) = channel();
            let thread = super::spawn(name.into(), move || keep_looking(look, &stopped))?;
            looking.push((stop, thread));
        }
        Some(Self { looking })
    }
}

/// Looks whenever `look` says to, until `stopped` closes.
fn keep_looking(mut look: Look, stopped: &Receiver<()>) {
    let mut next = look(Instant::now());
    while stopped.recv_timeout(next) == Err(RecvTimeoutError::Timeout) {
        next = look(Instant::now());
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        let threads: Vec<_> = self
            .looking
            .drain(..)
            .map(|(_stop, thread)| thread)
            .collect();
        for thread in threads {
            // A runtime thread only returns; a join error has nothing to report.
            let _joined = thread.join();
        }
    }
}
