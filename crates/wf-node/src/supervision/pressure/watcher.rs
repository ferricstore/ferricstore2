//! Looks at the memory and at the disk (ADR-054), marks what is short, and
//! tells the log. Each has a thread of its own (ADR-056): a disk may take
//! seconds to say how full it is, and memory fills in a tenth of one.

use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use wf_storage::cold::ColdStore;
use wf_storage::usage::{Resident, Space, log_bytes, snapshot_bytes};

use super::levels::{Levels, MIB, Owed, lasts};
use super::{Guard, KeepFree, Pressure, Resource};

/// How soon the memory is looked at again: at the least and at the most.
const MEMORY_LOOKS: (Duration, Duration) = (Duration::from_millis(1), Duration::from_millis(250));
/// How soon the disk is.
const DISK_LOOKS: (Duration, Duration) = (Duration::from_millis(20), Duration::from_secs(1));
/// How soon either is while it is short.
const SHORT_LOOKS: Duration = Duration::from_millis(20);
/// What is refused of a node that is short, as its log names it.
const NEW: &str = "new Flows";
/// What is refused as well once its memory is full (ADR-056).
const ADDS: &str = "values, schedules and signals that move no Flow";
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

/// Reads the disk of the node whose data is in `data` and whose cold files
/// are `cold`.
fn read_disk(data: &Path, cold: Arc<ColdStore>, pressure: Arc<Pressure>) -> ReadDisk {
    let (data, resident) = (data.to_path_buf(), Resident::open());
    Box::new(move || {
        let owed = Owed {
            snapshot: snapshot_bytes(&data),
            log: log_bytes(&data),
            values: cold.value_bytes(),
            unused: cold.unused_bytes(),
            held: resident.as_ref().and_then(Resident::read),
            room: u64::try_from(pressure.room()).unwrap_or(u64::MAX),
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

/// What the log was told of new Flows, by whichever looks: they are refused
/// for either.
pub(super) type New = Arc<Mutex<Told>>;

fn told(new: &New) -> MutexGuard<'_, Told> {
    new.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Looks at the memory the process holds.
pub(super) struct Memory {
    pub(super) pressure: Arc<Pressure>,
    /// The bytes the process may hold, and what tells those it does.
    pub(super) limit: u64,
    pub(super) read: ReadMemory,
    /// What the log was told of new Flows, and of what only adds to Flows.
    pub(super) new: New,
    pub(super) adds: Told,
}

impl Memory {
    /// One that keeps the process to the memory of `guard`; none when there is
    /// nothing to look at.
    pub(super) fn new(guard: &Guard, pressure: &Arc<Pressure>, new: &New) -> Option<Self> {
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
            new: Arc::clone(new),
            adds: Told::default(),
        })
    }

    /// Looks `now`; how long until the next look.
    pub(super) fn look(&mut self, now: Instant) -> Duration {
        give_back();
        let next = self.mark(now);
        told(&self.new).taken(now, NEW);
        self.adds.taken(now, ADDS);
        next
    }

    fn mark(&mut self, now: Instant) -> Duration {
        let (limit, Some(held)) = (self.limit, (self.read)()) else {
            return MEMORY_LOOKS.1;
        };
        let (levels, most) = (Levels::memory(limit), Levels::full(limit));
        let short = levels.short(held, self.pressure.short(Resource::Memory));
        let full = short && most.short(held, self.pressure.full());
        self.pressure.mark(Resource::Memory, short);
        self.pressure.mark_full(full);
        if !short {
            return lasts(levels.room(held), MEMORY_LOOKS);
        }
        let why = || {
            format!(
                "the process holds {} MiB of the {} MiB of memory it may",
                held / MIB,
                limit / MIB
            )
        };
        told(&self.new).refused(now, NEW, why);
        if full {
            self.adds.refused(now, ADDS, why);
            return SHORT_LOOKS;
        }
        lasts(most.room(held), (MEMORY_LOOKS.0, SHORT_LOOKS))
    }
}

/// Looks at the disk's space.
pub(super) struct Disk {
    pub(super) pressure: Arc<Pressure>,
    pub(super) keep: KeepFree,
    pub(super) read: ReadDisk,
    pub(super) new: New,
}

impl Disk {
    /// One that keeps the disk of the node whose data is in `data` and whose
    /// cold files are `cold` as free as `guard` says; none when there is
    /// nothing to look at.
    pub(super) fn new(
        guard: &Guard,
        (data, cold): (&Path, Arc<ColdStore>),
        pressure: &Arc<Pressure>,
        new: &New,
    ) -> Option<Self> {
        (guard.disk != KeepFree::Nothing).then(|| Self {
            pressure: Arc::clone(pressure),
            keep: guard.disk,
            read: read_disk(data, cold, Arc::clone(pressure)),
            new: Arc::clone(new),
        })
    }

    /// Looks `now`; how long until the next look.
    pub(super) fn look(&mut self, now: Instant) -> Duration {
        let next = self.mark(now);
        told(&self.new).taken(now, NEW);
        next
    }

    fn mark(&mut self, now: Instant) -> Duration {
        let Some((space, owed)) = (self.read)() else {
            return DISK_LOOKS.1;
        };
        let Some(levels) = Levels::disk(self.keep, space.size, owed.bytes()) else {
            return DISK_LOOKS.1;
        };
        let used = space.size.saturating_sub(space.free);
        let short = levels.short(used, self.pressure.short(Resource::Disk));
        self.pressure.mark(Resource::Disk, short);
        self.pressure.want_snapshot(short && owed.outdated());
        if !short {
            return lasts(levels.room(used), DISK_LOOKS);
        }
        told(&self.new).refused(now, NEW, || {
            format!(
                "the data directory's disk has {} MiB free, and the node keeps {} MiB",
                space.free / MIB,
                levels.free_at_stop(space) / MIB
            )
        });
        SHORT_LOOKS
    }
}
