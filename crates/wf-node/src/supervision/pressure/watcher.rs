//! Looks at the memory and at the disk (ADR-054), marks how little is left, and
//! tells the log. Each has a thread of its own (ADR-056): a disk may take
//! seconds to say how full it is, and memory fills in a tenth of one.

use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use wf_storage::cold::ColdStore;
use wf_storage::usage::{Resident, Space, log_bytes, snapshot_bytes};

use super::levels::{Levels, MIB, Owed, lasts, reserve};
use super::one::Still;
use super::{Guard, KeepFree, Level, Pressure, Resource};

/// How soon the memory is looked at again: at the least and at the most.
const MEMORY_LOOKS: (Duration, Duration) = (Duration::from_millis(1), Duration::from_millis(250));
/// How soon the disk is.
const DISK_LOOKS: (Duration, Duration) = (Duration::from_millis(20), Duration::from_secs(1));
/// How soon either is while it is short.
const SHORT_LOOKS: Duration = Duration::from_millis(20);
/// What is refused of a node that is short, as its log names it.
const NEW: &str = "new Flows";
/// What is refused as well once it is full (ADR-056).
const ADDS: &str = "values, schedules and signals that move no Flow";
/// What is near its end, but for a few a second (ADR-057).
const LARGE_NEEDS: &str = "most signals, moves, approvals and children of more than 1 KiB";
/// What is after that.
const NEEDS: &str = "most signals, effects, approvals, children and moves with values";
/// What is while the next snapshot has no more room than it takes.
const CHANGES: &str = "all changes";
/// How long these are taken again before the log says so: a node at its
/// level stops and starts many times a second.
const CALM: Duration = Duration::from_secs(10);

/// More than the allocator keeps in one page with other blocks.
const LARGE: usize = 4 * 1024 * 1024;

/// Has the allocator give the system the memory that was freed. It does so
/// soon after (`allocator`), but only when some thread takes or gives back a
/// page: an idle node held all its last burst had freed, and refused new
/// Flows with room for them. Nothing in the block is touched, so it takes no memory.
fn give_back() {
    drop(std::hint::black_box(Vec::<u8>::with_capacity(LARGE)));
}

/// Reads the bytes the process holds.
pub(super) type ReadMemory = Box<dyn FnMut() -> Option<u64> + Send>;
/// Reads the disk's space and what the node still writes there.
pub(super) type ReadDisk = Box<dyn FnMut() -> Option<(Space, Owed)> + Send>;

/// Where a node writes: its data directory, its cold files, and the bytes its
/// log was given and has not written.
pub(crate) type Written<'a> = (&'a Path, Arc<ColdStore>, Box<dyn Fn() -> u64 + Send>);

/// Reads the disk of the node that writes to `written`.
fn read_disk((data, cold, queued): Written<'_>, pressure: Arc<Pressure>) -> ReadDisk {
    let (data, resident) = (data.to_path_buf(), Resident::open());
    Box::new(move || {
        let waiting = queued().saturating_add(cold.waiting_bytes());
        let owed = Owed {
            snapshot: snapshot_bytes(&data),
            log: log_bytes(&data),
            values: cold.value_bytes(),
            unused: cold.unused_bytes(),
            held: resident.as_ref().and_then(Resident::read),
            room: u64::try_from(pressure.room()).unwrap_or(u64::MAX),
            waiting,
        };
        Some((Space::of(&data)?, owed))
    })
}

/// What the log was told of one kind of request.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Told {
    /// When it was last refused, once the log knows that it is.
    refused: Option<Instant>,
}

impl Told {
    /// Tells the log `what` is refused, and why, unless it knows.
    fn refused(&mut self, now: Instant, what: &str, why: impl FnOnce() -> String) {
        if self.refused.replace(now).is_none() {
            tracing::warn!("{what} are refused as busy: {}", why());
        }
    }

    /// Tells it that `what` is taken again, once it was for long enough.
    fn taken(&mut self, now: Instant, what: &str) {
        if let Some(refused) = self.refused
            && now.saturating_duration_since(refused) >= CALM
        {
            self.refused = None;
            tracing::info!("{what} are taken again");
        }
    }
}

/// What the log was told of each kind, by whichever looks: they are refused
/// for either.
#[derive(Debug, Default)]
pub(super) struct Kinds {
    new: Told,
    adds: Told,
    large: Told,
    small: Told,
    changes: Told,
}

pub(super) type Log = Arc<Mutex<Kinds>>;

/// Tells `log` what a node at `level` refuses, and why, and what it takes
/// again.
fn tell(log: &Log, now: Instant, level: Option<Level>, why: impl Fn() -> String) {
    let mut kinds = log.lock().unwrap_or_else(PoisonError::into_inner);
    let Kinds {
        new,
        adds,
        large,
        small,
        changes: _,
    } = &mut *kinds;
    for (told, what, from) in [
        (new, NEW, Level::Short),
        (adds, ADDS, Level::Full),
        (large, LARGE_NEEDS, Level::Slow),
        (small, NEEDS, Level::Spent),
    ] {
        if level >= Some(from) {
            told.refused(now, what, &why);
        } else {
            told.taken(now, what);
        }
    }
}

/// Looks at the memory the process holds.
pub(super) struct Memory {
    pub(super) pressure: Arc<Pressure>,
    /// The bytes the process may hold, and what tells those it does.
    pub(super) limit: u64,
    pub(super) read: ReadMemory,
    pub(super) log: Log,
    pub(super) still: Still,
}

impl Memory {
    /// One that keeps the process to the memory of `guard`; none when there is
    /// nothing to look at.
    pub(super) fn new(guard: &Guard, pressure: &Arc<Pressure>, log: &Log) -> Option<Self> {
        let limit = guard.memory?;
        let Some(resident) = Resident::open() else {
            tracing::warn!(
                "the memory limit is not kept: the system does not tell what the process holds"
            );
            return None;
        };
        Some(Self {
            pressure: Arc::clone(pressure),
            limit,
            read: Box::new(move || resident.read()),
            log: Arc::clone(log),
            still: Still::default(),
        })
    }

    /// Looks `now`; how long until the next look.
    pub(super) fn look(&mut self, now: Instant) -> Duration {
        give_back();
        let (limit, Some(held)) = (self.limit, (self.read)()) else {
            return MEMORY_LOOKS.1;
        };
        let levels = Levels::memory(limit);
        let level = levels.reached(held, self.pressure.level(Resource::Memory));
        self.pressure.mark(Resource::Memory, level);
        let lets = self.still.lets(level, (held, levels.last()), now);
        self.pressure.let_one(Resource::Memory, lets);
        tell(&self.log, now, level, || {
            format!(
                "the process holds {} MiB of the {} MiB of memory it may",
                held / MIB,
                limit / MIB
            )
        });
        let most = level.map_or(MEMORY_LOOKS.1, |_| SHORT_LOOKS);
        lasts(levels.until_next(held, level), (MEMORY_LOOKS.0, most))
    }
}

/// Looks at the disk's space.
pub(super) struct Disk {
    pub(super) pressure: Arc<Pressure>,
    pub(super) keep: KeepFree,
    pub(super) read: ReadDisk,
    pub(super) log: Log,
    pub(super) still: Still,
}

impl Disk {
    /// One that keeps the disk of the node that writes to `written` as free as
    /// `guard` says; none when there is nothing to look at.
    pub(super) fn new(
        guard: &Guard,
        written: Written<'_>,
        pressure: &Arc<Pressure>,
        log: &Log,
    ) -> Option<Self> {
        (guard.disk != KeepFree::Nothing).then(|| Self {
            pressure: Arc::clone(pressure),
            keep: guard.disk,
            read: read_disk(written, Arc::clone(pressure)),
            log: Arc::clone(log),
            still: Still::default(),
        })
    }

    /// Looks `now`; how long until the next look.
    pub(super) fn look(&mut self, now: Instant) -> Duration {
        // Before what waits is read, and that before what is free: what moves
        // on meanwhile counts twice until the next look, and never not at all.
        let given = self.pressure.log().given();
        let Some((space, owed)) = (self.read)() else {
            return DISK_LOOKS.1;
        };
        let free = space.free.saturating_sub(owed.waiting);
        let Some(levels) = Levels::disk(self.keep, space.size, owed.bytes()) else {
            return DISK_LOOKS.1;
        };
        let used = space.size.saturating_sub(free);
        let level = levels.reached(used, self.pressure.level(Resource::Disk));
        self.pressure.mark(Resource::Disk, level);
        let frees = level.is_some() && owed.outdated();
        self.pressure.want_snapshot(frees);
        let kept = reserve(self.keep, space.size, owed.for_snapshot());
        let room = frees.then(|| free.saturating_sub(kept));
        self.pressure.log().limit(given, room);
        let lets = self.still.lets(level, (used, levels.last()), now);
        self.pressure.let_one(Resource::Disk, lets);
        tell(&self.log, now, level, || {
            format!(
                "the data directory's disk has {} MiB free, and the node keeps {} MiB",
                free / MIB,
                levels.left_at(Level::Short, space.size) / MIB
            )
        });
        self.tell_changes(now, (free, kept));
        if level.is_some() {
            return SHORT_LOOKS;
        }
        lasts(levels.room(used), DISK_LOOKS)
    }

    /// Tells the log whether the shards wait for a snapshot that takes `kept`
    /// of the `free` bytes.
    fn tell_changes(&self, now: Instant, (free, kept): (u64, u64)) {
        let mut kinds = self.log.lock().unwrap_or_else(PoisonError::into_inner);
        if self.pressure.log().spent() {
            kinds.changes.refused(now, CHANGES, || {
                format!(
                    "the next snapshot lets the log go, and may need {} MiB of the {} MiB the \
                     data directory's disk has free",
                    kept / MIB,
                    free / MIB
                )
            });
        } else {
            kinds.changes.taken(now, CHANGES);
        }
    }
}
