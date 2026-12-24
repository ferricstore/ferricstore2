use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use wf_storage::usage::Space;

use super::levels::{self, Levels, MIB, lasts};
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
fn a_disk_keeps_what_finishing_its_flows_takes() -> Result<(), Box<dyn std::error::Error>> {
    let kept = |keep, size, snapshot| {
        let free = size;
        Levels::disk(keep, size, snapshot).map(|levels| levels.free_at_stop(Space { free, size }))
    };
    let needed = KeepFree::AsNeeded;
    // The log until the next snapshot; the Flows once more and that snapshot.
    assert_eq!(kept(needed, 100 * GIB, 0), Some(512 * MIB));
    assert_eq!(kept(needed, 100 * GIB, GIB), Some(2 * GIB + 512 * MIB));
    // A small disk does not keep most of itself.
    let small = kept(needed, GIB, GIB).ok_or("no level")?;
    assert_eq!(small / MIB, 307);
    assert_eq!(kept(KeepFree::Bytes(7), 100, 50), Some(7));
    assert_eq!(kept(KeepFree::Nothing, 100, 50), None);
    Ok(())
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
}

/// The bytes a process holds, and its disk's space with its snapshot's.
type Told = (Option<u64>, Option<(Space, u64)>);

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
        if let Ok(mut told) = self.0.lock() {
            let size = 100 * GIB;
            told.1 = free.map(|free| (Space { free, size }, 0));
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
