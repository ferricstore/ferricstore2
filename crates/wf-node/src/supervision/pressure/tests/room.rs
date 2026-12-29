//! What the log may still take before the next snapshot has no room
//! (ADR-057).

use std::sync::Arc;
use std::time::Instant;

use super::{GIB, Level, MIB, Machine, Owed, Resource, owed};

/// What stays free past the snapshot: a sixteenth of what does at first.
const SPARE: u64 = 32 * MIB;

fn mib(left: usize) -> u64 {
    u64::try_from(left).unwrap_or(u64::MAX) / MIB
}

#[test]
fn a_log_leaves_the_next_snapshot_its_room() {
    let machine = Machine::default();
    let mut watcher = machine.watcher();
    let pressure = Arc::clone(&watcher.pressure);
    let log = pressure.log();
    log.freed_by_snapshots(true);
    let mut look = |free, owed| {
        machine.owes(Some(free), owed);
        watcher.disk.look(Instant::now());
    };
    // The process holds 1 GiB, and so does a snapshot at most.
    let heavy = Owed {
        held: Some(GIB),
        ..owed(GIB, 8 * GIB)
    };
    look(90 * GIB, heavy);
    assert_eq!(log.left(), usize::MAX, "there is room for all of it");
    look(GIB + SPARE + 100 * MIB, heavy);
    assert_eq!(mib(log.left()), 100);
    assert!(!log.spent());
    // Each shard sees what the others gave it since.
    log.give(60 * 1024 * 1024);
    assert_eq!(mib(log.left()), 40);
    log.give(60 * 1024 * 1024);
    assert_eq!(log.left(), 0);
    assert!(log.spent());
    // What is on its way to the disk is not free any more.
    let waiting = Owed {
        waiting: 70 * MIB,
        ..heavy
    };
    look(GIB + SPARE + 100 * MIB, waiting);
    assert_eq!(mib(log.left()), 30);
    look(GIB, heavy);
    assert!(log.spent());
    // A snapshot let the log go.
    look(9 * GIB, owed(GIB, 0));
    assert_eq!(log.left(), usize::MAX);
}

#[test]
fn a_snapshot_is_waited_for_once_more_than_new_flows_are_refused() {
    let machine = Machine::default();
    let mut watcher = machine.watcher();
    let pressure = Arc::clone(&watcher.pressure);
    pressure.log().freed_by_snapshots(true);
    let heavy = Owed {
        held: Some(GIB),
        ..owed(GIB, 8 * GIB)
    };
    for (more, waited) in [(400, false), (200, true), (0, true), (900, false)] {
        machine.owes(Some(GIB + more * MIB), heavy);
        watcher.disk.look(Instant::now());
        assert_eq!(pressure.waits_for_snapshot(), waited, "{more} MiB more");
    }
}

#[test]
fn a_log_no_snapshot_lets_go_is_not_held_back() {
    let machine = Machine::default();
    let mut watcher = machine.watcher();
    let pressure = Arc::clone(&watcher.pressure);
    let log = pressure.log();
    let heavy = Owed {
        held: Some(GIB),
        ..owed(GIB, 8 * GIB)
    };
    let mut look = |owed| {
        machine.owes(Some(MIB), owed);
        watcher.disk.look(Instant::now());
        log.left()
    };
    // The member of a group: its snapshots come by entries.
    assert_eq!(look(heavy), usize::MAX);
    log.freed_by_snapshots(true);
    assert_eq!(look(heavy), 0);
    // The last one failed: nothing to wait for until one does not.
    log.freed_by_snapshots(false);
    assert_eq!(log.left(), usize::MAX);
    log.freed_by_snapshots(true);
    assert_eq!(log.left(), 0);
    // The disk is full of what the node has, not of its log: Flows go on
    // finishing.
    assert_eq!(look(owed(8 * GIB, MIB)), 0, "not known, it may be");
    let live = Owed {
        held: Some(8 * GIB),
        ..owed(8 * GIB, MIB)
    };
    assert_eq!(look(live), usize::MAX);
}

#[test]
fn what_is_on_its_way_to_the_disk_counts_as_there() {
    let machine = Machine::default();
    let mut watcher = machine.watcher();
    let pressure = Arc::clone(&watcher.pressure);
    for (waiting, expected) in [
        (0, None),
        (90 * MIB, Some(Level::Short)),
        (400 * MIB, Some(Level::Full)),
        (600 * MIB, Some(Level::End)),
    ] {
        let owed = Owed {
            waiting,
            ..owed(0, 0)
        };
        machine.owes(Some(600 * MIB), owed);
        watcher.disk.look(Instant::now());
        assert_eq!(pressure.level(Resource::Disk), expected, "{waiting}");
    }
}

#[test]
fn a_snapshot_that_is_written_takes_its_room_once() {
    let machine = Machine::default();
    let mut watcher = machine.watcher();
    let pressure = Arc::clone(&watcher.pressure);
    let log = pressure.log();
    log.freed_by_snapshots(true);
    let whole = GIB + SPARE + 100 * MIB;
    for written in [0, GIB / 2, GIB] {
        let owed = Owed {
            held: Some(GIB),
            unfinished: written,
            ..owed(GIB, 8 * GIB)
        };
        machine.owes(Some(whole - written), owed);
        watcher.disk.look(Instant::now());
        assert_eq!(mib(log.left()), 100, "{} MiB written", written / MIB);
        assert_eq!(pressure.level(Resource::Disk), Some(Level::Full));
    }
}
