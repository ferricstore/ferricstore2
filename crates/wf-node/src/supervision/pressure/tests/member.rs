//! What a group's member looks after, whoever leads (ADR-060): the entries
//! another member sends find room on its disk, or are not taken.

use std::sync::{Arc, Mutex};
use std::time::Instant;

use wf_ports::consensus::reserves::{Common, Left, Reserves};

use super::super::Member;
use super::{GIB, Level, MIB, Machine, Owed, Resource, Role, Watcher, Whose, owed};
use crate::supervision::shard::sink::Backlog;

/// What entries leave free: a sixteenth of what the node keeps at first.
const FLOOR: u64 = 32 * MIB;

/// A member that follows, what looks at its disk, and what its group asks.
fn follower(machine: &Machine) -> (Watcher, Member) {
    let watcher = machine.watcher_of(&Whose {
        role: Role::follower(),
        member: true,
    });
    watcher.pressure.log().freed_by_snapshots(true);
    let member = Member::new(
        Arc::clone(&watcher.pressure),
        Backlog::new(usize::MAX),
        Role::follower(),
    );
    (watcher, member)
}

/// What is owed by a member that holds `held` bytes and has a log of `log`.
const fn holding(held: u64, log: u64) -> Owed {
    Owed {
        held: Some(held),
        ..owed(held, log)
    }
}

#[test]
fn entries_leave_a_disk_nothing_would_free_a_little() {
    let machine = Machine::default();
    let (mut watcher, member) = follower(&machine);
    assert_eq!(member.left().room, None, "nobody looked");
    assert!(member.take(GIB));
    let mut look = |free| {
        machine.owes(Some(free), holding(8 * GIB, MIB));
        watcher.disk.look(Instant::now());
    };
    look(90 * GIB);
    assert_eq!(member.left().room, Some(90 * GIB - FLOOR));
    look(FLOOR + 100 * MIB);
    assert_eq!(member.left().room, Some(100 * MIB));
    assert!(member.take(60 * MIB));
    assert_eq!(member.left().room, Some(40 * MIB), "what it took counts");
    assert!(!member.take(GIB), "far more than there is room for");
    assert_eq!(
        member.left().room,
        Some(40 * MIB),
        "what it did not does not"
    );
    // The last of them may reach into what is left: a member that has some
    // room never refuses what is on its way for good.
    assert!(member.take(50 * MIB));
    assert_eq!(member.left().room, Some(0));
    assert!(!member.take(1));
    // Nor do its own shards give it more, were it to lead: a log that cannot
    // be written stops its member.
    assert_eq!(watcher.pressure.log().left(), 0);
}

#[test]
fn entries_leave_the_next_snapshot_its_room() {
    let machine = Machine::default();
    let (mut watcher, member) = follower(&machine);
    let mut look = |free, owed| {
        machine.owes(Some(free), owed);
        watcher.disk.look(Instant::now());
    };
    look(GIB + FLOOR + 100 * MIB, holding(GIB, 8 * GIB));
    assert_eq!(member.left().room, Some(100 * MIB));
    assert!(member.wants_snapshot() && member.fits(0, true));
    look(GIB - 1, holding(GIB, 8 * GIB));
    assert_eq!(member.left().room, Some(0));
    assert!(member.wants_snapshot() && !member.fits(0, true));
    // Its Flows are all live, but the log is long: a member lets it go before
    // its entries are due, as they may be of any size.
    look(GIB + FLOOR + 100 * MIB, holding(GIB, 128 * MIB));
    assert!(member.wants_snapshot());
    look(GIB + FLOOR + 100 * MIB, holding(GIB, 127 * MIB));
    assert!(!member.wants_snapshot(), "not worth one");
}

#[test]
fn a_snapshot_another_member_sends_leaves_a_little_too() {
    let machine = Machine::default();
    let (mut watcher, member) = follower(&machine);
    assert!(member.fits(GIB, true), "nobody looked");
    machine.owes(Some(GIB), owed(0, 0));
    watcher.disk.look(Instant::now());
    assert!(member.fits(GIB - FLOOR, false));
    assert!(!member.fits(GIB - FLOOR + 1, false));
}

/// Each alone fits; the two of them at once filled the disk, and a snapshot
/// that finds none stops its member.
#[test]
fn a_snapshot_another_member_sends_fits_beside_the_one_being_written() {
    let machine = Machine::default();
    let (mut watcher, member) = follower(&machine);
    let mut look = |free, unfinished| {
        let owed = Owed {
            unfinished,
            ..holding(GIB, 8 * GIB)
        };
        machine.owes(Some(free), owed);
        watcher.disk.look(Instant::now());
    };
    look(2 * GIB, 0);
    assert!(member.fits(0, true) && member.fits(GIB, false));
    assert!(!member.fits(GIB, true));
    assert!(member.fits(GIB - FLOOR, true));
    assert!(!member.fits(GIB - FLOOR + 1, true));
    // Half of its own is written, and not free any more.
    look(2 * GIB - 512 * MIB, 512 * MIB);
    assert!(member.fits(GIB - FLOOR, true));
    assert!(!member.fits(GIB - FLOOR + 1, true));
}

#[test]
fn a_member_says_how_far_its_memory_and_disk_have_run_down() {
    let machine = Machine::default();
    let (mut watcher, member) = follower(&machine);
    let mut left = |memory, free| {
        machine.holds(Some(memory));
        machine.has_free(Some(free));
        watcher.look(Instant::now());
        let left = member.left();
        (left.memory, left.disk, left.small, left.large)
    };
    assert_eq!(left(GIB, 90 * GIB), (0, 0, true, true));
    assert_eq!(left(89 * GIB, 90 * GIB), (1, 0, true, true));
    assert_eq!(left(GIB, 250 * MIB), (0, 2, true, true));
    // One of each size for each look, and it still waits once it was told.
    assert_eq!(left(GIB, 60 * MIB), (0, 4, true, true));
    assert_eq!(member.left().level(), 4);
    assert_eq!(left(100 * GIB, 60 * MIB), (5, 4, false, false));
    assert_eq!(left(GIB, 90 * GIB), (0, 0, true, true));
}

#[test]
fn a_leader_goes_by_what_most_members_have() {
    let machine = Machine::default();
    let (watcher, member) = follower(&machine);
    let pressure = &watcher.pressure;
    let common = |level, small, large, until| {
        member.group(Some(Common {
            level,
            small,
            large,
            until,
        }));
    };
    common(0, true, true, None);
    assert!(!pressure.any());
    common(1, true, true, Some(100));
    assert!(pressure.any() && !pressure.either(Level::Full));
    assert_eq!(member.left(), Left::AMPLE, "it has room itself");
    assert_eq!(pressure.log().left(), 100);
    assert_eq!(member.left().room, None);
    pressure.log().give(60);
    assert_eq!(pressure.log().left(), 40);
    assert!(!pressure.log().spent(), "its own disk has room");
    common(4, true, false, Some(0));
    assert!(pressure.either(Level::Spent) && !pressure.either(Level::End));
    assert_eq!(pressure.log().left(), 0);
    assert!(!pressure.takes_needed(true));
    assert!(pressure.takes_needed(false));
    assert!(!pressure.takes_needed(false), "one for each answer");
    common(u8::MAX, false, false, Some(0));
    assert!(pressure.at(Resource::Group, Level::End));
    // It leads no more.
    member.group(None);
    assert!(!pressure.any());
    assert_eq!(pressure.log().left(), usize::MAX);
}

#[test]
fn what_the_group_has_not_committed_is_not_given_yet() {
    let machine = Machine::default();
    let watcher = machine.watcher();
    let backlog = Backlog::new(usize::MAX);
    let member = Member::new(
        Arc::clone(&watcher.pressure),
        Arc::clone(&backlog),
        Role::single(),
    );
    watcher.pressure.log().give(100);
    let proposed = backlog.add(60);
    assert_eq!(member.given(), 40);
    drop(proposed);
    assert_eq!(member.given(), 100);
}

/// The lines the log got.
#[derive(Clone, Default)]
struct Lines(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Lines {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if let Ok(mut lines) = self.0.lock() {
            lines.extend_from_slice(bytes);
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A leader that hands on for its full disk serves no more while the group
/// still tells it what most members have: the log heard ten times in a fifth
/// of a second that it was short.
#[test]
fn a_leader_that_hands_on_says_once_that_it_is_short() {
    let machine = Machine::default();
    let (mut watcher, member) = follower(&machine);
    machine.owes(Some(50 * MIB), holding(8 * GIB, MIB));
    let lines = Lines::default();
    let writer = lines.clone();
    let log = tracing_subscriber::fmt().with_writer(move || writer.clone());
    tracing::subscriber::with_default(log.finish(), || {
        for _ in 0..3 {
            watcher.disk.look(Instant::now());
            member.group(Some(Common {
                level: 1,
                small: true,
                large: true,
                until: None,
            }));
        }
    });
    let lines = lines.0.lock().map(|lines| lines.clone());
    let lines = String::from_utf8_lossy(&lines.unwrap_or_default()).into_owned();
    assert_eq!(lines.lines().count(), 1, "{lines}");
    assert!(lines.contains("this member is short of room"), "{lines}");
}
