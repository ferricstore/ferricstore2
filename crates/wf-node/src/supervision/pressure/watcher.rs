//! Looks at the memory and the disk (ADR-054), marks what is short, and
//! tells the log.

use std::path::Path;
use std::sync::Arc;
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
/// How long new Flows are taken again before the log says so: a node at its
/// level stops and starts many times a second.
const CALM: Duration = Duration::from_secs(10);

/// More than the allocator keeps in one page with other blocks.
const LARGE: usize = 4 * 1024 * 1024;

/// Has the allocator give the system the memory that was freed. It does so a
/// second after, but only when some thread takes or gives back a page: an
/// idle node held all its last burst had freed, and refused new Flows with
/// room for them. Nothing in the block is touched, so it takes no memory.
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

/// Looks at the memory and the disk, and marks what is short.
pub(super) struct Watcher {
    pub(super) pressure: Arc<Pressure>,
    /// The bytes the process may hold, and what tells those it does.
    pub(super) memory: Option<(u64, ReadMemory)>,
    pub(super) disk: (KeepFree, ReadDisk),
    /// When the disk is looked at again; at once when it was not yet.
    pub(super) disk_due: Option<Instant>,
    /// When the node was last short, once the log was told that it is.
    pub(super) told: Option<Instant>,
}

impl Watcher {
    /// One that keeps the node whose data is in `data` and whose cold files
    /// are `cold` to `guard`; none when there is nothing to look at.
    pub(super) fn new(
        guard: &Guard,
        (data, cold): (&Path, Arc<ColdStore>),
        pressure: &Arc<Pressure>,
    ) -> Option<Self> {
        let memory = guard.memory.and_then(|limit| {
            let Some(resident) = Resident::open() else {
                tracing::warn!(
                    "the memory limit is not kept: the system does not tell what the process holds"
                );
                return None;
            };
            let read: ReadMemory = Box::new(move || resident.read());
            Some((limit, read))
        });
        if memory.is_none() && guard.disk == KeepFree::Nothing {
            return None;
        }
        Some(Self {
            pressure: Arc::clone(pressure),
            memory,
            disk: (guard.disk, read_disk(data, cold, Arc::clone(pressure))),
            disk_due: None,
            told: None,
        })
    }

    /// Looks at what is due `now`; how long until the next look.
    pub(super) fn look(&mut self, now: Instant) -> Duration {
        give_back();
        let memory = self.look_at_memory(now);
        let disk = match self.disk_due.map(|due| due.saturating_duration_since(now)) {
            Some(left) if !left.is_zero() => left,
            _ => {
                let next = self.look_at_disk(now);
                self.disk_due = now.checked_add(next);
                next
            }
        };
        self.tell_calm(now);
        memory.min(disk)
    }

    fn look_at_memory(&mut self, now: Instant) -> Duration {
        let Some((limit, read)) = &mut self.memory else {
            return MEMORY_LOOKS.1;
        };
        let (limit, Some(held)) = (*limit, read()) else {
            return MEMORY_LOOKS.1;
        };
        let levels = Levels::memory(limit);
        if !levels.short(held, self.pressure.short(Resource::Memory)) {
            self.pressure.mark(Resource::Memory, false);
            return lasts(levels.room(held), MEMORY_LOOKS);
        }
        self.pressure.mark(Resource::Memory, true);
        self.tell_short(now, || {
            format!(
                "the process holds {} MiB of the {} MiB of memory it may",
                held / MIB,
                limit / MIB
            )
        });
        SHORT_LOOKS
    }

    fn look_at_disk(&mut self, now: Instant) -> Duration {
        let (keep, read) = &mut self.disk;
        if *keep == KeepFree::Nothing {
            return DISK_LOOKS.1;
        }
        let Some((space, owed)) = read() else {
            return DISK_LOOKS.1;
        };
        let Some(levels) = Levels::disk(*keep, space.size, owed.bytes()) else {
            return DISK_LOOKS.1;
        };
        let used = space.size.saturating_sub(space.free);
        let short = levels.short(used, self.pressure.short(Resource::Disk));
        self.pressure.mark(Resource::Disk, short);
        self.pressure.want_snapshot(short && owed.outdated());
        if !short {
            return lasts(levels.room(used), DISK_LOOKS);
        }
        self.tell_short(now, || {
            format!(
                "the data directory's disk has {} MiB free, and the node keeps {} MiB",
                space.free / MIB,
                levels.free_at_stop(space) / MIB
            )
        });
        SHORT_LOOKS
    }

    /// Tells the log that new Flows are refused, unless it knows.
    fn tell_short(&mut self, now: Instant, why: impl FnOnce() -> String) {
        if self.told.replace(now).is_none() {
            tracing::warn!("new Flows are refused as busy: {}", why());
        }
    }

    /// Tells the log that new Flows are taken again, once they were for long
    /// enough.
    fn tell_calm(&mut self, now: Instant) {
        if let Some(short) = self.told
            && now.saturating_duration_since(short) >= CALM
        {
            self.told = None;
            tracing::info!("new Flows are taken again");
        }
    }
}
