use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use wf_storage::usage::Space;

use super::levels::{self, Levels, MIB, Owed, lasts};
use super::watcher::Watcher;
use super::{Guard, KeepFree, Pressure, Resource};

const GIB: u64 = 1024 * MIB;

fn stops_at(limit: u64) -> u64 {
    limit - Levels::memory(limit).room(0)
}

#[test]
fn memory_keeps_a_part_for_what_is_under_way() {
    // An eighth or so of a big machine, more of a small one, never most.
    assert_eq!(stops_at(100 * GIB) / GIB, 12);
    assert_eq!(stops_at(GIB) / MIB, 160);
    assert_eq!(stops_at(512 * MIB) / MIB, 153);
    assert_eq!(stops_at(100 * MIB) / MIB, 30);
}

#[test]
fn a_short_node_stays_short_until_it_has_room_again() {
    let levels = Levels::memory(100 * GIB);
    assert!(!levels.short(87 * GIB, false));
    assert!(levels.short(89 * GIB, false));
    assert!(levels.short(87 * GIB, true));
    assert!(!levels.short(83 * GIB, true));
}

#[test]
fn a_disk_has_room_until_only_the_log_s_part_is_free() {
    let roomy = |free, size| levels::roomy(Space { free, size });
    assert!(roomy(513 * MIB, 100 * GIB));
    assert!(!roomy(512 * MIB, 100 * GIB));
    assert!(roomy(301 * MIB, 1000 * MIB));
    assert!(!roomy(299 * MIB, 1000 * MIB));
}

/// What is owed by a node whose snapshot takes `snapshot` bytes and whose
/// log takes `log`.
const fn owed(snapshot: u64, log: u64) -> Owed {
    Owed {
        snapshot,
        log,
        values: 0,
        unused: 0,
        held: None,
        room: u64::MAX,
    }
}

#[test]
fn a_disk_keeps_what_the_node_must_still_write() -> Result<(), Box<dyn std::error::Error>> {
    let kept = |keep, size, owed: Owed| {
        let free = size;
        Levels::disk(keep, size, owed.bytes())
            .map(|levels| levels.free_at_stop(Space { free, size }))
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
fn big_values_on_their_way_take_a_part_of_a_small_machine() {
    let sending = |limit, shards| levels::sending(limit, shards) as u64 / MIB;
    assert_eq!(sending(None, 16), 64);
    assert_eq!(sending(Some(64 * GIB), 16), 64);
    assert_eq!(sending(Some(512 * MIB), 4), 8);
    // One at a time goes whatever the limit is, or what waits never would.
    assert_eq!(levels::sending(Some(100), 16), 1);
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

    fn watcher(&self) -> Watcher {
        let (memory, disk) = (Self::clone(self), Self::clone(self));
        Watcher {
            pressure: Arc::new(Pressure::new(&Guard::default(), 1)),
            memory: Some((
                100 * GIB,
                Box::new(move || memory.0.lock().ok().and_then(|told| told.0)),
            )),
            disk: (
                KeepFree::AsNeeded,
                Box::new(move || disk.0.lock().ok().and_then(|told| told.1)),
            ),
            disk_due: None,
            told: None,
        }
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
        // The disk is not looked at with every look at the memory.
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
