use std::sync::atomic::{AtomicU64, Ordering};

use openraft::impls::Entry;
use wf_ports::consensus::log::EntryId;

use super::super::codec;
use super::super::proposal::Proposal;
use super::*;

/// Runs `test` on a runtime whose clock stands still but for what the test
/// moves it.
fn paused(test: impl Future<Output = ()>) -> std::io::Result<()> {
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    let runtime = runtime.enable_time().start_paused(true).build()?;
    runtime.block_on(test);
    Ok(())
}

const fn at(level: u8) -> Left {
    Left {
        memory: 0,
        disk: level,
        small: level < 5,
        large: level < 3,
        room: Some(100),
    }
}

/// What most of voters at `levels` have.
fn most_of(levels: &[u8]) -> Common {
    let lefts: Vec<_> = levels.iter().map(|level| (at(*level), None)).collect();
    common(&lefts, levels.len() / 2 + 1)
}

#[test]
fn a_group_has_what_the_least_of_its_best_majority_has() {
    assert_eq!(most_of(&[0, 0, 5]).level, 0, "one alone holds nobody up");
    assert_eq!(most_of(&[0, 5, 2]).level, 2);
    assert_eq!(most_of(&[5, 5, 0]).level, 5);
    assert_eq!(most_of(&[4]).level, 4);
    assert_eq!(most_of(&[0, 1]).level, 1, "two need each other");
    assert_eq!(most_of(&[0, 1, 5, 5, 0]).level, 1);
    let one = common(&[(at(5), Some(0))], 2);
    assert_eq!(one, UNKNOWN, "too few to say anything of most");
}

#[test]
fn one_more_goes_ahead_only_once_most_have_room_for_it() {
    let (all, small, none) = (at(2), at(3), at(5));
    let of = |lefts: [Left; 3]| {
        let common = common(&lefts.map(|left| (left, None)), 2);
        (common.small, common.large)
    };
    assert_eq!(of([all, all, none]), (true, true));
    assert_eq!(of([all, small, none]), (true, false));
    assert_eq!(of([all, none, none]), (false, false));
}

#[test]
fn the_log_goes_as_far_as_most_can_follow() {
    let until = |ends: [Option<u64>; 3]| common(&ends.map(|end| (at(1), end)), 2).until;
    assert_eq!(until([Some(10), Some(30), Some(20)]), Some(20));
    assert_eq!(until([None, Some(30), Some(20)]), Some(30));
    assert_eq!(until([None, None, Some(0)]), None);
}

/// A node with the reserves the test gives it, that keeps what it is told.
#[derive(Default)]
struct Node {
    given: AtomicU64,
    wants: std::sync::atomic::AtomicBool,
    room: Mutex<Option<u64>>,
    disk: std::sync::atomic::AtomicU8,
    told: Mutex<Vec<Option<Common>>>,
}

impl Reserves for Node {
    fn left(&self) -> Left {
        let room = *self.room.lock().unwrap_or_else(PoisonError::into_inner);
        Left {
            room,
            disk: self.disk.load(Ordering::Relaxed),
            ..Left::AMPLE
        }
    }

    fn wants_snapshot(&self) -> bool {
        self.wants.load(Ordering::Relaxed)
    }

    fn given(&self) -> u64 {
        self.given.load(Ordering::Relaxed)
    }

    fn group(&self, common: Option<Common>) {
        let mut told = self.told.lock().unwrap_or_else(PoisonError::into_inner);
        told.push(common);
    }
}

impl Node {
    fn last(&self) -> Option<Common> {
        let told = self.told.lock().unwrap_or_else(PoisonError::into_inner);
        told.last().copied().flatten()
    }
}

/// Member 1 leads members 2 and 3 in `term`; `whole` says which of them hold
/// all that is committed.
fn leads(supplies: &Supplies, term: u64, whole: [bool; 2]) -> bool {
    let voters = BTreeMap::from([(1, true), (2, whole[0]), (3, whole[1])]);
    supplies.leads(&Led {
        own: 1,
        term,
        voters,
    })
}

#[test]
fn a_voter_that_says_nothing_for_a_while_is_none_of_the_majority() -> std::io::Result<()> {
    paused(async {
        let node = Arc::new(Node::default());
        let supplies = Supplies::of(Arc::clone(&node) as _);
        let level = || node.last().map(|common| common.level);
        assert!(!leads(&supplies, 1, [true; 2]), "nobody is short yet");
        assert_eq!(level(), Some(0), "a new leader waits for them");
        supplies.heard(2, at(1), 0);
        assert!(
            leads(&supplies, 1, [true; 2]),
            "one is, and is asked again soon"
        );
        assert_eq!(level(), Some(0));
        tokio::time::advance(SILENT).await;
        supplies.heard(3, at(1), 0);
        leads(&supplies, 1, [true; 2]);
        assert_eq!(level(), Some(1), "one silent, one short, and itself");
        tokio::time::advance(SILENT).await;
        // What it is given then waits for one of them, as it always did
        // (ADR-018): their silence says nothing of their room.
        leads(&supplies, 1, [true; 2]);
        assert_eq!(level(), Some(0), "both silent");
        assert!(supplies.lately().is_empty());
        supplies.follows();
        assert_eq!(node.last(), None);
        leads(&supplies, 1, [true; 2]);
        assert_eq!(level(), Some(0), "it leads anew");
    })
}

#[test]
fn a_member_s_room_is_counted_from_when_it_was_asked() -> std::io::Result<()> {
    paused(async {
        let node = Arc::new(Node::default());
        let supplies = Supplies::of(Arc::clone(&node) as _);
        let asked = supplies.given();
        node.given.store(70, Ordering::Relaxed);
        supplies.heard(2, at(1), asked);
        supplies.heard(3, Left::NONE, asked);
        leads(&supplies, 1, [true; 2]);
        let until = node.last().and_then(|common| common.until);
        assert_eq!(until, Some(100), "not 170: what it was given since counts");
    })
}

#[test]
fn a_snapshot_is_needed_as_soon_as_whoever_needs_it_most_says() -> std::io::Result<()> {
    paused(async {
        let node = Arc::new(Node::default());
        let supplies = Supplies::of(Arc::clone(&node) as _);
        assert_eq!(supplies.needed(), Need::None);
        supplies.answer(Need::Soon);
        assert_eq!(supplies.needed(), Need::Soon);
        node.wants.store(true, Ordering::Relaxed);
        *node.room.lock().unwrap_or_else(PoisonError::into_inner) = Some(0);
        assert_eq!(supplies.needed(), Need::Now);
        node.wants.store(false, Ordering::Relaxed);
        assert_eq!(supplies.needed(), Need::Soon);
        tokio::time::advance(SILENT).await;
        assert_eq!(supplies.needed(), Need::None, "asked too long ago");
        supplies.answer(Need::Now);
        supplies.answer(Need::None);
        assert_eq!(supplies.needed(), Need::None, "it has what it needed");
    })
}

#[test]
fn a_snapshot_is_needed_at_once_while_clients_wait_for_it() {
    let node = Arc::new(Node::default());
    let supplies = Supplies::of(Arc::clone(&node) as _);
    let needs = |level, room, wants| {
        node.disk.store(level, Ordering::Relaxed);
        node.wants.store(wants, Ordering::Relaxed);
        *node.room.lock().unwrap_or_else(PoisonError::into_inner) = room;
        supplies.needs()
    };
    assert_eq!(needs(0, None, false), Need::None);
    assert_eq!(
        needs(5, Some(0), false),
        Need::None,
        "it would free nothing"
    );
    assert_eq!(needs(1, Some(9), true), Need::Soon, "only new Flows wait");
    assert_eq!(needs(2, Some(9), true), Need::Now);
    assert_eq!(needs(1, Some(0), true), Need::Now);
}

#[test]
fn a_leader_yields_once_its_disk_stayed_short_and_another_member_has_room() -> std::io::Result<()> {
    paused(async {
        let node = Arc::new(Node::default());
        let supplies = Supplies::of(Arc::clone(&node) as _);
        let after = async |has: Option<u64>, others: [u8; 2], wait: Duration| {
            tokio::time::advance(wait).await;
            *node.room.lock().unwrap_or_else(PoisonError::into_inner) = has;
            supplies.heard(2, at(others[0]), 0);
            supplies.heard(3, at(others[1]), 0);
            // One that does not vote cannot lead.
            supplies.heard(4, at(0), 0);
            leads(&supplies, 1, [true; 2]);
            supplies.yields(1)
        };
        let (moment, long) = (Duration::from_millis(1), YIELDS_AFTER);
        let almost = long.saturating_sub(moment);
        assert!(!after(None, [0, 0], long).await, "it has room");
        assert!(!after(Some(0), [0, 0], long).await, "short from now on");
        assert!(!after(Some(0), [0, 0], almost).await);
        assert!(!after(None, [0, 0], moment).await, "it came back");
        assert!(!after(Some(0), [1, 5], moment).await);
        assert!(!after(Some(0), [1, 5], long).await, "nobody is better off");
        assert!(after(Some(0), [1, 0], moment).await);
        assert!(supplies.has_room(3) && !supplies.has_room(2));
        assert!(
            after(None, [1, 1], moment).await,
            "it takes no more requests"
        );
        supplies.follows();
        assert!(!supplies.yields(1));
        assert!(!after(Some(0), [0, 0], moment).await, "it leads anew");
    })
}

/// A node whose disk has room for so many bytes of snapshots, its own next
/// one ten of them.
struct Disk(u64);

impl Reserves for Disk {
    fn fits(&self, others: u64, own: bool) -> bool {
        others + if own { 10 } else { 0 } <= self.0
    }
}

/// A member that wrote its own while another member's came in ran out of
/// disk, though either fitted.
#[test]
fn snapshots_written_at_once_fit_together_or_one_of_them_waits() {
    let small = Arc::new(Supplies::of(Arc::new(Disk(25))));
    let own = small.writes_own();
    assert!(own.is_some());
    assert!(small.receives(16).is_none(), "not beside its own");
    let first = small.receives(8);
    assert!(first.is_some());
    assert!(small.receives(8).is_none(), "nor two more");
    drop(first);
    let second = small.receives(15);
    assert!(second.is_some());
    drop(own);
    // What comes in is newer than what it would write.
    assert!(!small.may_write_own() && small.writes_own().is_none());
    drop(second);
    assert!(small.may_write_own() && small.writes_own().is_some());
    assert!(small.receives(25).is_some() && small.receives(26).is_none());
}

/// A log writes where each entry is beside what it holds: a stream of small
/// ones took twice the bytes that were counted.
#[test]
fn an_entry_counts_with_what_the_log_writes_around_it() {
    struct Counts(AtomicU64);
    impl Reserves for Counts {
        fn take(&self, bytes: u64) -> bool {
            self.0.store(bytes, Ordering::Relaxed);
            true
        }
    }
    let node = Arc::new(Counts(AtomicU64::new(0)));
    let supplies = Supplies::of(Arc::clone(&node) as _);
    let entry = |index| Entry {
        log_id: codec::log_id(EntryId {
            term: 1,
            node: 1,
            index,
        }),
        payload: EntryPayload::Normal(Proposal::of(&[b"tiny"])),
    };
    let entries: Vec<_> = (0..10).map(entry).collect();
    let written: usize = entries
        .iter()
        .map(|entry| codec::encode(entry).map_or(0, |bytes| bytes.len() + 24))
        .sum();
    assert!(supplies.take(&entries));
    assert!(node.0.load(Ordering::Relaxed) >= written as u64);
}

#[test]
fn a_leader_yields_to_none_that_lacks_what_is_committed_and_anew_in_each_term()
-> std::io::Result<()> {
    paused(async {
        let node = Arc::new(Node::default());
        let supplies = Supplies::of(Arc::clone(&node) as _);
        *node.room.lock().unwrap_or_else(PoisonError::into_inner) = Some(0);
        let after = async |term: u64, whole: bool| {
            tokio::time::advance(YIELDS_AFTER).await;
            supplies.heard(2, at(1), 0);
            supplies.heard(3, at(0), 0);
            leads(&supplies, term, [true, whole]);
            supplies.yields(term)
        };
        assert!(!after(1, true).await, "short from now on");
        assert!(!after(1, false).await, "the one with room is behind");
        assert!(after(1, true).await, "it caught up");
        // It was elected again before anybody saw that it led no more.
        assert!(!supplies.yields(2), "not in a term it did not wait in");
        assert!(!after(2, true).await, "short in this term from now on");
        assert!(after(2, true).await);
    })
}
