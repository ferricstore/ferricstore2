//! Whether the node is short of memory or of disk (ADR-054): one thread looks
//! at what the process holds and one at what the disk has left, the more often
//! the closer either is to its limit, and they mark what is short. While
//! anything is, the node refuses the requests that start Flows as busy, and
//! goes on with all that finish them. The less is left, the more of the rest
//! it refuses as well (ADR-056, ADR-057). A group's leader goes by what most
//! of the members have, too, and each member looks after its own disk
//! (ADR-060).

mod levels;
mod member;
mod one;
mod room;
mod snapshots;
#[cfg(test)]
mod tests;
mod watcher;

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use wf_storage::unsynced::Unsynced;
use wf_storage::usage::Resident;

use super::shard::role::Role;
use levels::Levels;
pub(crate) use levels::roomy;
pub(crate) use member::Member;
use one::Ones;
pub(crate) use room::LogRoom;
use snapshots::SnapshotRoom;
use watcher::Written;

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
    /// Whichever of the two most of the group's members have least of, on
    /// the one that leads (ADR-060).
    Group,
}

/// How little of a thing is left, each less than the one before.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Level {
    /// No new Flows are taken (ADR-054).
    Short,
    /// Nor what only adds to Flows (ADR-056).
    Full,
    /// What a Flow may need before it ends is taken one at a time when it is
    /// large (ADR-057).
    Slow,
    /// Then only while nothing grows, and what is small one at a time.
    Spent,
    /// All of it only while nothing grows; and all that finishes Flows.
    End,
}

impl Level {
    /// Every level, the first reached first.
    pub(crate) const ALL: [Self; 5] = [Self::Short, Self::Full, Self::Slow, Self::Spent, Self::End];
    /// The bits of one resource: one for each level it has reached.
    const BITS: u32 = 0b1_1111;

    /// The bit only a resource at this level or past it has.
    const fn bit(self) -> u32 {
        match self {
            Self::Short => 0b0_0001,
            Self::Full => 0b0_0010,
            Self::Slow => 0b0_0100,
            Self::Spent => 0b0_1000,
            Self::End => 0b1_0000,
        }
    }

    /// From where on what a Flow needs, `large` or not, is taken one at a
    /// time.
    const fn one_at_a_time(large: bool) -> Self {
        if large { Self::Slow } else { Self::Spent }
    }

    /// The bits of a resource at this level: its own and those before.
    const fn reached(self) -> u32 {
        (self.bit() << 1).wrapping_sub(1)
    }
}

impl Resource {
    /// Every one.
    const ALL: [Self; 3] = [Self::Memory, Self::Disk, Self::Group];
    /// The node's own.
    const OWN: [Self; 2] = [Self::Memory, Self::Disk];

    /// Where its bits are.
    const fn shift(self) -> u32 {
        match self {
            Self::Memory => 0,
            Self::Disk => 8,
            Self::Group => 16,
        }
    }
}

/// What the node is short of now, for every thread to see.
pub(crate) struct Pressure {
    short: AtomicU32,
    /// The requests that bring a Flow something that may go ahead while these
    /// are taken one at a time (ADR-057).
    ones: Ones,
    /// Whether a snapshot would free some of the disk that is short.
    wants_snapshot: AtomicBool,
    /// What the log may still take of it.
    log: LogRoom,
    /// The snapshots there is room for there.
    snapshots: SnapshotRoom,
    /// What the node's log was told of all this.
    told: Mutex<watcher::Kinds>,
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
            short: AtomicU32::new(0),
            ones: Ones::default(),
            wants_snapshot: AtomicBool::new(false),
            log: LogRoom::default(),
            snapshots: SnapshotRoom::default(),
            told: Mutex::default(),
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
        self.at(resource, Level::Short)
    }

    /// Whether `resource` is at `level` or past it.
    pub(crate) fn at(&self, resource: Resource, level: Level) -> bool {
        self.short.load(Ordering::Relaxed) & (level.bit() << resource.shift()) != 0
    }

    /// Whether any of them is.
    pub(crate) fn either(&self, level: Level) -> bool {
        let bits = Resource::ALL.map(|of| level.bit() << of.shift());
        let bits = bits.into_iter().fold(0, |all, bits| all | bits);
        self.short.load(Ordering::Relaxed) & bits != 0
    }

    /// The level `resource` is at.
    fn level(&self, resource: Resource) -> Option<Level> {
        let mut levels = Level::ALL.into_iter().rev();
        levels.find(|level| self.at(resource, *level))
    }

    /// Whether a request that brings a Flow something may go ahead now: any
    /// while there is room, and one at a time near the end of either, a
    /// `large` one sooner.
    pub(crate) fn takes_needed(&self, large: bool) -> bool {
        let one = Level::one_at_a_time(large);
        Resource::ALL
            .into_iter()
            .all(|resource| !self.at(resource, one) || self.ones.take(resource, large))
    }

    /// Whether the node itself has room for one of those, which goes on
    /// waiting: a member says so to the one that leads.
    fn has_room(&self, large: bool) -> bool {
        let one = Level::one_at_a_time(large);
        Resource::OWN
            .into_iter()
            .all(|resource| !self.at(resource, one) || self.ones.waits(resource, large))
    }

    fn told(&self) -> MutexGuard<'_, watcher::Kinds> {
        self.told.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The snapshots the disk has room for.
    const fn snapshots(&self) -> &SnapshotRoom {
        &self.snapshots
    }

    /// Says whether `resource` lets one more go ahead, of those not large and
    /// of those that are.
    pub(crate) fn let_one(&self, resource: Resource, [small, large]: [bool; 2]) {
        self.ones.give(resource, false, small);
        self.ones.give(resource, true, large);
    }

    /// What the log may still take of the disk.
    pub(crate) const fn log(&self) -> &LogRoom {
        &self.log
    }

    /// Whether that snapshot is waited for: changes are refused until it
    /// frees some, and not new Flows alone.
    pub(crate) fn waits_for_snapshot(&self) -> bool {
        self.log.spent() || self.at(Resource::Disk, Level::Full)
    }

    /// Whether the disk is short and a snapshot would free some of it.
    pub(crate) fn wants_snapshot(&self) -> bool {
        self.wants_snapshot.load(Ordering::Relaxed)
    }

    /// Says whether one would.
    pub(crate) fn want_snapshot(&self, wants: bool) {
        self.wants_snapshot.store(wants, Ordering::Relaxed);
    }

    /// Marks `resource` as at `level`, or as short of nothing. One thread
    /// marks each; between the two steps it is at the lesser of both levels.
    pub(crate) fn mark(&self, resource: Resource, level: Option<Level>) {
        let shift = resource.shift();
        let reached = level.map_or(0, Level::reached) << shift;
        let others = !(Level::BITS << shift);
        self.short.fetch_and(others | reached, Ordering::Relaxed);
        self.short.fetch_or(reached, Ordering::Relaxed);
    }
}

/// The threads that look, one for each thing there is to look at; they stop
/// when this is dropped.
pub(crate) struct Watch {
    /// What stops each, and the thread.
    looking: Vec<(Sender<()>, JoinHandle<()>)>,
}

/// Whose memory and disk are looked at.
#[derive(Clone)]
pub(crate) struct Whose {
    /// Whether the node decides what clients ask for now, and so refuses it.
    pub(crate) role: Role,
    /// Whether it is a member of a group, which looks after its own disk
    /// whoever leads.
    pub(crate) member: bool,
}

impl Whose {
    /// The time `now`, and whether the node refuses clients then.
    fn at(&self, now: Instant) -> (Instant, bool) {
        (now, self.role.serves())
    }
}

/// Looks at one thing now, and says how long until it is to be again.
type Look = Box<dyn FnMut(Instant) -> Duration + Send>;

impl Watch {
    /// Looks once, so that a node opened short takes no new Flow, and then
    /// on threads of its own; `None` when one does not start. `disk` is where
    /// the node writes, and `whose` says what it is.
    pub(crate) fn start(
        guard: &Guard,
        disk: Written<'_>,
        pressure: &Arc<Pressure>,
        whose: &Whose,
    ) -> Option<Self> {
        let mut looks: Vec<(&'static str, Look)> = Vec::new();
        if let Some(mut memory) = watcher::Memory::new(guard, pressure, whose) {
            memory.look(Instant::now());
            looks.push(("wf-memory", Box::new(move |now| memory.look(now))));
        }
        if let Some(mut disk) = watcher::Disk::new(guard, disk, pressure, whose) {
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
