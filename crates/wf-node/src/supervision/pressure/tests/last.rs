//! What is marked of a memory and of a disk that go on filling (ADR-057).

use std::sync::Arc;
use std::time::{Duration, Instant};

use super::{GIB, KeepFree, Level, MIB, Machine, Pressure, Resource};

/// The level `resource` is at.
fn level(pressure: &Pressure, resource: Resource) -> Option<Level> {
    Level::ALL
        .into_iter()
        .rev()
        .find(|level| pressure.at(resource, *level))
}

#[test]
fn a_disk_that_goes_on_filling_passes_every_level_and_comes_back() {
    let machine = Machine::default();
    let mut watcher = machine.watcher();
    let pressure = Arc::clone(&watcher.pressure);
    let mut now = Instant::now();
    machine.holds(Some(GIB));
    for (free, expected) in [
        (600 * MIB, None),
        (500 * MIB, Some(Level::Short)),
        (250 * MIB, Some(Level::Full)),
        (120 * MIB, Some(Level::Slow)),
        (60 * MIB, Some(Level::Spent)),
        (30 * MIB, Some(Level::End)),
        (0, Some(Level::End)),
        (70 * MIB, Some(Level::Spent)),
        (140 * MIB, Some(Level::Slow)),
        (350 * MIB, Some(Level::Short)),
        (700 * MIB, None),
        // All at once.
        (10 * MIB, Some(Level::End)),
        (90 * GIB, None),
    ] {
        machine.has_free(Some(free));
        now += Duration::from_secs(2);
        watcher.look(now);
        let marked = level(&pressure, Resource::Disk);
        assert_eq!(marked, expected, "{} MiB free", free / MIB);
        assert_eq!(level(&pressure, Resource::Memory), None);
    }
}

#[test]
fn bytes_to_keep_free_have_the_same_levels() {
    let machine = Machine::default();
    let mut watcher = machine.watcher();
    watcher.disk.keep = KeepFree::Bytes(8 * GIB);
    let pressure = Arc::clone(&watcher.pressure);
    for (free, expected) in [
        (9 * GIB, None),
        (7 * GIB, Some(Level::Short)),
        (3 * GIB, Some(Level::Full)),
        (3 * GIB / 2, Some(Level::Slow)),
        (3 * GIB / 4, Some(Level::Spent)),
        (GIB / 4, Some(Level::End)),
    ] {
        machine.has_free(Some(free));
        watcher.look(Instant::now());
        let marked = level(&pressure, Resource::Disk);
        assert_eq!(marked, expected, "{} MiB free", free / MIB);
    }
}

#[test]
fn memory_that_goes_on_filling_passes_every_level_and_comes_back() {
    let machine = Machine::default();
    let mut watcher = machine.watcher();
    let pressure = Arc::clone(&watcher.pressure);
    let now = Instant::now();
    let mut reached = Vec::new();
    let mut looks = |held| {
        machine.holds(Some(held));
        let next = watcher.look(now);
        let marked = level(&pressure, Resource::Memory);
        if reached.last() != Some(&marked) {
            reached.push(marked);
        }
        (marked, next)
    };
    for gib in 80..100 {
        for part in 0..8 {
            let (marked, next) = looks(gib * GIB + part * GIB / 8);
            let near = marked.is_none() || next <= Duration::from_millis(20);
            assert!(near, "{gib} GiB held: {marked:?}, next in {next:?}");
        }
    }
    for half in (160..200).rev() {
        looks(half * GIB / 2);
    }
    let up = Level::ALL.map(Some);
    let [short, full, slow, spent, end] = up;
    let back = [spent, slow, full, short, None];
    assert_eq!(reached[..6], [None, short, full, slow, spent, end]);
    assert_eq!(reached[6..], back);
}

#[test]
fn what_a_flow_needs_goes_one_at_a_time_near_the_end() {
    let machine = Machine::default();
    let mut watcher = machine.watcher();
    let pressure = Arc::clone(&watcher.pressure);
    let mut now = Instant::now();
    // How many of 50 are taken in 10 looks, large and small.
    let mut taken = |memory, free| {
        machine.holds(Some(memory));
        machine.has_free(Some(free));
        [true, false].map(|large| {
            let mut taken = 0;
            for _ in 0..10 {
                now += Duration::from_secs(1);
                watcher.memory.look(now);
                watcher.disk.look(now);
                taken += (0..5).filter(|_| pressure.takes_needed(large)).count();
            }
            taken
        })
    };
    let (roomy, slow, spent) = (90 * GIB, 120 * MIB, 60 * MIB);
    assert_eq!(taken(GIB, roomy), [50, 50]);
    let (full, near) = (94 * GIB + 300 * MIB, 95 * GIB + 500 * MIB);
    assert_eq!(taken(full, roomy), [50, 50], "full");
    // One for each look at what is short.
    assert_eq!(taken(GIB, slow), [10, 50]);
    assert_eq!(taken(GIB, spent), [10, 10]);
    assert_eq!(taken(GIB, 0), [0, 0]);
    // Of both the one with less left says.
    assert_eq!(taken(near, slow), [10, 10]);
    assert_eq!(taken(100 * GIB, slow), [0, 0]);
    assert_eq!(taken(100 * GIB, roomy), [0, 0]);
    assert_eq!(taken(GIB, roomy), [50, 50]);
}

/// Flows that all wait for a signal give nothing back until one is taken: a
/// node at its end that took none never got away from there.
#[test]
fn a_node_at_its_end_takes_one_at_a_time_while_nothing_grows() {
    let machine = Machine::default();
    let mut watcher = machine.watcher();
    let pressure = Arc::clone(&watcher.pressure);
    let mut now = Instant::now();
    // How many of 50 are taken in 10 looks 20 ms apart, large and small.
    let mut taken = |held: u64, free: u64, after: u64| {
        machine.holds(Some(held));
        machine.has_free(Some(free));
        now += Duration::from_secs(after);
        let mut taken = [0, 0];
        for _ in 0..10 {
            now += Duration::from_millis(20);
            watcher.memory.look(now);
            watcher.disk.look(now);
            for (taken, large) in taken.iter_mut().zip([true, false]) {
                *taken += (0..5).filter(|_| pressure.takes_needed(large)).count();
            }
        }
        taken
    };
    let roomy = 90 * GIB;
    assert_eq!(taken(96 * GIB, roomy, 0), [10, 10]);
    // What went ahead took more than it gave back: none for ten seconds.
    assert_eq!(taken(96 * GIB + 64 * MIB, roomy, 0), [0, 0]);
    assert_eq!(taken(96 * GIB + 128 * MIB, roomy, 5), [0, 0]);
    assert_eq!(taken(96 * GIB + 128 * MIB, roomy, 5), [10, 10]);
    // Less is held again: they go on.
    assert_eq!(taken(96 * GIB, roomy, 0), [10, 10]);
    // Past half of what is left there, none at all.
    assert_eq!(taken(98 * GIB, roomy, 60), [0, 0]);
    assert_eq!(taken(98 * GIB, roomy, 60), [0, 0]);
    assert_eq!(taken(96 * GIB, roomy, 60), [10, 10]);

    // The same for the disk.
    let end = 28 * MIB;
    assert_eq!(taken(GIB, end, 60), [10, 10]);
    assert_eq!(taken(GIB, end - 2 * MIB, 0), [0, 0]);
    assert_eq!(taken(GIB, end - 2 * MIB, 11), [10, 10]);
    assert_eq!(taken(GIB, 8 * MIB, 60), [0, 0]);
    // And both together only when neither grows.
    assert_eq!(taken(96 * GIB, end - 4 * MIB, 60), [10, 10]);
    assert_eq!(taken(96 * GIB, end - 6 * MIB, 0), [0, 0]);
}
