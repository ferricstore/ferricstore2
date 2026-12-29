//! Looks at the memory and at the disk (ADR-054), marks how little is left, and
//! tells the log. Each has a thread of its own (ADR-056): a disk may take
//! seconds to say how full it is, and memory fills in a tenth of one.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use wf_storage::cold::ColdStore;
use wf_storage::usage::{Resident, Space, log_bytes, snapshot_bytes, unfinished_bytes};

use super::levels::{Levels, MIB, Owed, lasts, least, reserve};
use super::one::Still;
use super::{Guard, KeepFree, Level, Pressure, Resource, Whose};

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
            unfinished: unfinished_bytes(&data),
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

/// What the log was told of one thing that goes on for a while.
#[derive(Clone, Copy, Debug, Default)]
struct Told {
    /// When it last was so, once the log knows that it is.
    since: Option<Instant>,
}

impl Told {
    /// It is so `now`; whether the log does not know yet.
    fn begins(&mut self, now: Instant) -> bool {
        self.since.replace(now).is_none()
    }

    /// It is not; whether the log is to know, as that is so for long enough.
    fn ends(&mut self, now: Instant) -> bool {
        let over = self
            .since
            .is_some_and(|last| now.saturating_duration_since(last) >= CALM);
        if over {
            self.since = None;
        }
        over
    }

    /// Tells the log whether `what` is `refused`, and why.
    fn refused(&mut self, now: Instant, refused: bool, what: &str, why: impl FnOnce() -> String) {
        if refused && self.begins(now) {
            tracing::warn!("{what} are refused as busy: {}", why());
        } else if !refused && self.ends(now) {
            tracing::info!("{what} are taken again");
        }
    }
}

/// What the log was told of a node that is short, by whichever looks: it is
/// for either.
#[derive(Debug, Default)]
pub(super) struct Kinds {
    new: Told,
    adds: Told,
    large: Told,
    small: Told,
    changes: Told,
    /// Of a member that does not lead, and so refuses no client.
    follows: Told,
    entries: Told,
}

/// Tells the log what a node at `level` refuses, and why, and what it takes
/// again. One that does not `serve` refuses no client.
pub(super) fn tell(
    pressure: &Pressure,
    (now, serves): (Instant, bool),
    level: Option<Level>,
    why: impl Fn() -> String,
) {
    let mut kinds = pressure.told();
    if !serves {
        let (follows, entries) = (kinds.follows, kinds.entries);
        *kinds = Kinds {
            follows,
            entries,
            ..Kinds::default()
        };
        if level.is_some() && kinds.follows.begins(now) {
            tracing::warn!("this member is short of room: {}", why());
        } else if level.is_none() && kinds.follows.ends(now) {
            tracing::info!("this member has room again");
        }
        return;
    }
    kinds.follows = Told::default();
    let Kinds {
        new,
        adds,
        large,
        small,
        ..
    } = &mut *kinds;
    for (told, what, from) in [
        (new, NEW, Level::Short),
        (adds, ADDS, Level::Full),
        (large, LARGE_NEEDS, Level::Slow),
        (small, NEEDS, Level::Spent),
    ] {
        told.refused(now, level >= Some(from), what, &why);
    }
}

/// Tells it whether the log is `spent`, and why: a node that serves takes no
/// change then, and a member that does not none of its group's.
pub(super) fn tell_changes(
    pressure: &Pressure,
    (now, serves): (Instant, bool),
    spent: bool,
    why: impl FnOnce() -> String,
) {
    let mut kinds = pressure.told();
    if serves {
        kinds.entries = Told::default();
        kinds.changes.refused(now, spent, CHANGES, why);
    } else if spent && kinds.entries.begins(now) {
        tracing::warn!(
            "this member takes no more of its group's changes: {}",
            why()
        );
    } else if !spent && kinds.entries.ends(now) {
        tracing::info!("this member takes its group's changes again");
    }
}

/// Looks at the memory the process holds.
pub(super) struct Memory {
    pub(super) pressure: Arc<Pressure>,
    /// The bytes the process may hold, and what tells those it does.
    pub(super) limit: u64,
    pub(super) read: ReadMemory,
    pub(super) whose: Whose,
    pub(super) still: Still,
}

impl Memory {
    /// One that keeps the process to the memory of `guard`; none when there is
    /// nothing to look at.
    pub(super) fn new(guard: &Guard, pressure: &Arc<Pressure>, whose: &Whose) -> Option<Self> {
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
            whose: whose.clone(),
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
        tell(&self.pressure, self.whose.at(now), level, || {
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
    pub(super) whose: Whose,
    pub(super) still: Still,
}

impl Disk {
    /// One that keeps the disk of the node that writes to `written` as free as
    /// `guard` says; none when there is nothing to look at.
    pub(super) fn new(
        guard: &Guard,
        written: Written<'_>,
        pressure: &Arc<Pressure>,
        whose: &Whose,
    ) -> Option<Self> {
        (guard.disk != KeepFree::Nothing).then(|| Self {
            pressure: Arc::clone(pressure),
            keep: guard.disk,
            read: read_disk(written, Arc::clone(pressure)),
            whose: whose.clone(),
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
        let long = self.whose.member && owed.logged_much(space.size);
        let frees = level.is_some() && (owed.outdated() || long);
        self.pressure.want_snapshot(frees);
        let kept = reserve(self.keep, space.size, owed.rest_of_snapshot());
        let room = frees.then(|| free.saturating_sub(kept));
        self.pressure.log().limit(given, room);
        let least = least(self.keep, space.size);
        if self.whose.member {
            let kept = if frees { kept.max(least) } else { least };
            let room = free.saturating_sub(kept);
            self.pressure.log().limit_entries(given, room, least >> 1);
        }
        self.pressure.snapshots().is(
            free >= owed.for_snapshot(),
            free.saturating_sub(least),
            owed.rest_of_snapshot(),
        );
        let lets = self.still.lets(level, (used, levels.last()), now);
        self.pressure.let_one(Resource::Disk, lets);
        tell(&self.pressure, self.whose.at(now), level, || {
            format!(
                "the data directory's disk has {} MiB free, and the node keeps {} MiB",
                free / MIB,
                levels.left_at(Level::Short, space.size) / MIB
            )
        });
        let spent = self.pressure.log().spent();
        tell_changes(&self.pressure, self.whose.at(now), spent, || {
            let (free, kept) = (free / MIB, kept / MIB);
            let disk = format!("the data directory's disk has {free} MiB free");
            if frees {
                format!("{disk}, and the next snapshot, which lets the log go, needs {kept} MiB")
            } else {
                format!("{disk}, and a snapshot would let little of it go")
            }
        });
        if level.is_some() {
            return SHORT_LOOKS;
        }
        lasts(levels.room(used), DISK_LOOKS)
    }
}
