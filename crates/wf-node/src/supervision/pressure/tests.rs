use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use wf_storage::usage::Space;

use super::levels::{Levels, MIB, Owed, lasts};
use super::one::Still;
use super::{Guard, KeepFree, Level, Pressure, Resource, Role, Watch, Whose, watcher};

mod last;
mod member;
mod room;

const GIB: u64 = 1024 * MIB;

/// What is owed by a node whose snapshot takes `snapshot` bytes and whose
/// log takes `log`.
const fn owed(snapshot: u64, log: u64) -> Owed {
    Owed {
        snapshot,
        unfinished: 0,
        log,
        values: 0,
        unused: 0,
        held: None,
        room: u64::MAX,
        waiting: 0,
    }
}

#[test]
fn a_disk_keeps_what_the_node_must_still_write() -> Result<(), Box<dyn std::error::Error>> {
    let kept = |keep, size, owed: Owed| {
        Levels::disk(keep, size, owed.bytes()).map(|levels| levels.left_at(Level::Short, size))
    };
    let needed = KeepFree::AsNeeded;
    let log = 512 * MIB;
    assert_eq!(kept(needed, 100 * GIB, owed(0, 0)), Some(log));
    // The next snapshot holds what the last one did and what came since: a
    // node that filled fast had a small snapshot, and a log the next one
    // filled the disk with.
    assert_eq!(kept(needed, 100 * GIB, owed(GIB, 0)), Some(GIB + log));
    assert_eq!(
        kept(needed, 100 * GIB, owed(GIB, 3 * GIB)),
        Some(4 * GIB + log)
    );
    // Values on disk are written once more as their Flows finish.
    let values = 7 * GIB;
    let big = Owed {
        values,
        ..owed(GIB, 0)
    };
    assert_eq!(kept(needed, 100 * GIB, big), Some(8 * GIB + log));
    // Only the log's part is less on a small disk.
    let small = kept(needed, GIB, owed(100 * MIB, 0)).ok_or("no level")?;
    assert_eq!(small / MIB, 407);
    assert_eq!(kept(KeepFree::Bytes(7), 100, owed(50, 50)), Some(7));
    assert_eq!(kept(KeepFree::Nothing, 100, owed(50, 50)), None);
    Ok(())
}

#[test]
fn a_snapshot_takes_no_more_than_the_process_holds() {
    // An idle node's log holds what its Flows no longer are.
    let idle = Owed {
        held: Some(60 * MIB),
        ..owed(10 * MIB, 380 * MIB)
    };
    assert_eq!(idle.bytes(), 60 * MIB);
    // What there is no room for in memory is on the disk twice for a while.
    let crowded = Owed {
        room: 100 * MIB,
        ..owed(GIB, 0)
    };
    assert_eq!(crowded.bytes(), 2 * GIB - 100 * MIB);
}

#[test]
fn a_snapshot_is_worth_taking_when_it_replaces_more_than_it_takes() {
    let held = |held, snapshot, log| {
        let held = Some(held);
        Owed {
            held,
            ..owed(snapshot, log)
        }
        .outdated()
    };
    assert!(!held(GIB, GIB, 10 * MIB));
    assert!(held(100 * MIB, GIB, 10 * MIB));
    assert!(held(100 * MIB, 0, GIB));
    // A small disk was full of a log nothing let go.
    assert!(held(112 * MIB, 0, 181 * MIB));
    // Cold files no Flow is in any more go with the next one too.
    let unused = Owed {
        held: Some(GIB),
        unused: 2 * GIB,
        ..owed(GIB, 0)
    };
    assert!(unused.outdated());
    // Not known, it may be; a small one is not worth it.
    assert!(owed(GIB, 0).outdated());
    assert!(!owed(MIB, MIB).outdated());
}

#[test]
fn a_level_that_is_near_is_looked_at_sooner() {
    let within = (Duration::from_millis(1), Duration::from_millis(250));
    assert_eq!(lasts(100 * GIB, within), Duration::from_millis(250));
    assert_eq!(lasts(0, within), Duration::from_millis(1));
    let near = lasts(40 * MIB, within);
    assert!((9..11).contains(&near.as_millis()), "{near:?}");
}

#[test]
fn memory_is_looked_at_while_a_disk_does_not_answer() -> Result<(), Box<dyn std::error::Error>> {
    let (answers, disk) = mpsc::channel::<()>();
    let (looked, looks) = mpsc::channel();
    let watch = Watch::of(vec![
        (
            "disk",
            Box::new(move |_| {
                let _answered = disk.recv();
                Duration::from_secs(1)
            }),
        ),
        (
            "memory",
            Box::new(move |_| {
                let _told = looked.send(());
                Duration::from_millis(1)
            }),
        ),
    ])
    .ok_or("no thread")?;
    let told: Vec<_> = (0..5)
        .map(|_| looks.recv_timeout(Duration::from_secs(5)))
        .collect();
    // The disk answers, or its thread would never end.
    drop(answers);
    drop(watch);
    assert_eq!(told, [Ok(()); 5]);
    Ok(())
}

/// The bytes a process holds, and its disk's space with what is owed.
type Told = (Option<u64>, Option<(Space, Owed)>);

/// What the watcher reads next.
#[derive(Clone, Default)]
struct Machine(Arc<Mutex<Told>>);

impl Machine {
    fn holds(&self, memory: Option<u64>) {
        if let Ok(mut told) = self.0.lock() {
            told.0 = memory;
        }
    }

    fn has_free(&self, free: Option<u64>) {
        self.owes(free, owed(0, 0));
    }

    fn owes(&self, free: Option<u64>, owed: Owed) {
        if let Ok(mut told) = self.0.lock() {
            let size = 100 * GIB;
            told.1 = free.map(|free| (Space { free, size }, owed));
        }
    }

    /// What looks at a node of its own.
    fn watcher(&self) -> Watcher {
        self.watcher_of(&Whose {
            role: Role::single(),
            member: false,
        })
    }

    fn watcher_of(&self, whose: &Whose) -> Watcher {
        let (memory, disk) = (Self::clone(self), Self::clone(self));
        let pressure = Arc::new(Pressure::new(&Guard::default(), 1));
        Watcher {
            memory: watcher::Memory {
                pressure: Arc::clone(&pressure),
                limit: 100 * GIB,
                read: Box::new(move || memory.0.lock().ok().and_then(|told| told.0)),
                whose: whose.clone(),
                still: Still::default(),
            },
            disk: watcher::Disk {
                pressure: Arc::clone(&pressure),
                keep: KeepFree::AsNeeded,
                read: Box::new(move || disk.0.lock().ok().and_then(|told| told.1)),
                whose: whose.clone(),
                still: Still::default(),
            },
            pressure,
        }
    }
}

/// Both that look, one after the other.
struct Watcher {
    pressure: Arc<Pressure>,
    memory: watcher::Memory,
    disk: watcher::Disk,
}

impl Watcher {
    /// How long until memory is looked at again.
    fn look(&mut self, now: Instant) -> Duration {
        self.disk.look(now);
        self.memory.look(now)
    }
}

#[test]
fn memory_that_fills_up_is_marked_until_it_has_room_again() {
    let machine = Machine::default();
    let mut watcher = machine.watcher();
    let pressure = Arc::clone(&watcher.pressure);
    let now = Instant::now();
    machine.holds(Some(GIB));
    assert_eq!(watcher.look(now), Duration::from_millis(250));
    assert!(!pressure.any());
    // Closer, it looks sooner.
    machine.holds(Some(88 * GIB - 40 * MIB));
    let next = watcher.look(now);
    assert!(next < Duration::from_millis(20), "{next:?}");
    assert!(!pressure.any());
    machine.holds(Some(89 * GIB));
    watcher.look(now);
    assert!(pressure.any() && pressure.short(Resource::Memory));
    assert!(!pressure.short(Resource::Disk));
    machine.holds(Some(86 * GIB));
    let next = watcher.look(now);
    assert!(pressure.any());
    assert!(next < Duration::from_millis(50), "{next:?}");
    machine.holds(Some(80 * GIB));
    watcher.look(now);
    assert!(!pressure.any());
}

#[test]
fn memory_that_goes_on_filling_is_marked_full_until_it_has_room_again() {
    let machine = Machine::default();
    let mut watcher = machine.watcher();
    let pressure = Arc::clone(&watcher.pressure);
    let now = Instant::now();
    let limit = 100 * GIB;
    let full = limit - Levels::memory(limit).left_at(Level::Full, limit);
    machine.holds(Some(89 * GIB));
    watcher.look(now);
    assert!(pressure.short(Resource::Memory) && !pressure.at(Resource::Memory, Level::Full));
    // While it is short it looks the sooner the closer full is.
    machine.holds(Some(full.saturating_sub(20 * MIB)));
    let next = watcher.look(now);
    assert!(next < Duration::from_millis(10), "{next:?}");
    assert!(!pressure.at(Resource::Memory, Level::Full));
    machine.holds(Some(full));
    watcher.look(now);
    assert!(pressure.at(Resource::Memory, Level::Full) && pressure.short(Resource::Memory));
    machine.holds(None);
    watcher.look(now);
    assert!(
        pressure.at(Resource::Memory, Level::Full),
        "a reading that fails changes nothing"
    );
    machine.holds(Some(88 * GIB));
    watcher.look(now);
    assert!(pressure.short(Resource::Memory) && !pressure.at(Resource::Memory, Level::Full));
    // All at once, and gone at once.
    machine.holds(Some(99 * GIB));
    watcher.look(now);
    assert!(pressure.at(Resource::Memory, Level::Full));
    machine.holds(Some(GIB));
    watcher.look(now);
    assert!(!pressure.any() && !pressure.at(Resource::Memory, Level::Full));
}

#[test]
fn a_disk_that_fills_up_is_marked_until_it_has_room_again() {
    let machine = Machine::default();
    let mut watcher = machine.watcher();
    let pressure = Arc::clone(&watcher.pressure);
    let mut now = Instant::now();
    machine.holds(Some(GIB));
    for (free, short) in [
        (90 * GIB, false),
        (500 * MIB, true),
        (600 * MIB, true),
        (700 * MIB, false),
    ] {
        machine.has_free(Some(free));
        now += Duration::from_secs(2);
        watcher.look(now);
        assert_eq!(pressure.short(Resource::Disk), short, "{free} free");
        assert!(!pressure.short(Resource::Memory));
    }
}

#[test]
fn a_snapshot_is_asked_for_only_while_the_disk_is_short() {
    let machine = Machine::default();
    let mut watcher = machine.watcher();
    let pressure = Arc::clone(&watcher.pressure);
    let mut now = Instant::now();
    for (free, owed, asked) in [
        (90 * GIB, owed(GIB, GIB), false),
        (MIB, owed(GIB, GIB), true),
        (MIB, owed(0, MIB), false),
        (MIB, owed(GIB, GIB), true),
        (90 * GIB, owed(GIB, GIB), false),
    ] {
        machine.owes(Some(free), owed);
        now += Duration::from_secs(2);
        watcher.look(now);
        assert_eq!(pressure.wants_snapshot(), asked, "{free} free, {owed:?}");
    }
}

#[test]
fn a_reading_that_fails_changes_nothing() {
    let machine = Machine::default();
    let mut watcher = machine.watcher();
    let pressure = Arc::clone(&watcher.pressure);
    let mut now = Instant::now();
    machine.holds(None);
    machine.has_free(None);
    watcher.look(now);
    assert!(!pressure.any());
    machine.holds(Some(95 * GIB));
    machine.has_free(Some(MIB));
    now += Duration::from_secs(2);
    watcher.look(now);
    assert!(pressure.short(Resource::Memory) && pressure.short(Resource::Disk));
    machine.holds(None);
    machine.has_free(None);
    now += Duration::from_secs(2);
    watcher.look(now);
    assert!(pressure.short(Resource::Memory) && pressure.short(Resource::Disk));
}
