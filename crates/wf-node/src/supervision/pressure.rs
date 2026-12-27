//! Whether the node is short of memory or of disk (ADR-054): a thread looks
//! at what the process holds and at what the disk has left, the more often
//! the closer either is to its limit, and marks what is short. While
//! anything is, the node refuses the requests that start Flows as busy, and
//! goes on with all that finish them.

mod levels;
#[cfg(test)]
mod tests;
mod watcher;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::mpsc::{RecvTimeoutError, Sender, channel};
use std::thread::JoinHandle;
use std::time::Instant;

use wf_storage::cold::ColdStore;
use wf_storage::usage::Resident;

use levels::Levels;
pub(crate) use levels::roomy;
use watcher::Watcher;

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
        let bit = resource.bit();
        if short {
            self.short.fetch_or(bit, Ordering::Relaxed);
        } else {
            self.short.fetch_and(!bit, Ordering::Relaxed);
        }
    }
}

/// The thread that looks, when there is anything to look at; it stops when
/// this is dropped.
pub(crate) struct Watch {
    stop: Option<Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl Watch {
    /// Looks once, so that a node opened short takes no new Flow, and then
    /// on a thread of its own; `None` when the thread does not start. `disk`
    /// is where the node's data is, and its cold files.
    pub(crate) fn start(
        guard: &Guard,
        disk: (&Path, Arc<ColdStore>),
        pressure: &Arc<Pressure>,
    ) -> Option<Self> {
        let Some(mut watcher) = Watcher::new(guard, disk, pressure) else {
            return Some(Self {
                stop: None,
                thread: None,
            });
        };
        let mut next = watcher.look(Instant::now());
        let (stop, stopped) = channel();
        let thread = super::spawn("wf-pressure".into(), move || {
            while stopped.recv_timeout(next) == Err(RecvTimeoutError::Timeout) {
                next = watcher.look(Instant::now());
            }
        })?;
        Some(Self {
            stop: Some(stop),
            thread: Some(thread),
        })
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        self.stop = None;
        if let Some(thread) = self.thread.take() {
            // A runtime thread only returns; a join error has nothing to report.
            let _joined = thread.join();
        }
    }
}
