//! What a woken claim is told, and when it passes its wake on.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use wf_application::commands::queue::Partition;

use super::super::board::Board;
use super::super::epochs::EpochTable;
use super::super::model::{Arrival, ArrivalPartition, Parked, PartitionScope, Wake};
use super::super::woken::Woken;
use super::{Log, arrival, parked_entry, take_log};

const TYPE: &[u8] = b"jobs";

/// A board and its wakes, with what each claim is told.
pub(super) struct Fixture {
    board: Board,
    epochs: EpochTable,
    log: Log,
    epoch: u64,
    t0: Instant,
}

impl Fixture {
    pub(super) fn new() -> Self {
        let epochs = EpochTable::new();
        Self {
            board: Board::new(epochs.clone()),
            log: Arc::new(Mutex::new(Vec::new())),
            epoch: epochs.epoch_for(TYPE),
            epochs,
            t0: Instant::now(),
        }
    }

    pub(super) fn at(&self, seconds: u64) -> Instant {
        self.t0 + Duration::from_secs(seconds)
    }

    /// Parks waiter `id` of any partition after `change`.
    pub(super) fn park(&mut self, id: usize, change: impl FnOnce(&mut Parked)) {
        let mut entry = parked_entry(id, TYPE, PartitionScope::Any, self.epoch, &self.log);
        let log = Arc::clone(&self.log);
        entry.resume = Box::new(move |wake| {
            if let Ok(mut log) = log.lock() {
                log.push((id, unseen(wake)));
            }
        });
        change(&mut entry);
        self.board.park(entry, self.t0);
    }

    fn arrive(&mut self, name: &str) -> Result<Vec<(usize, Wake)>, String> {
        self.arrive_at(name, self.t0)
    }

    pub(super) fn arrive_at(
        &mut self,
        name: &str,
        now: Instant,
    ) -> Result<Vec<(usize, Wake)>, String> {
        self.board.arrived(&[in_partition(name)], now);
        take_log(&self.log)
    }

    /// What the claims were told since the last look.
    pub(super) fn told(&self) -> Result<Vec<(usize, Wake)>, String> {
        take_log(&self.log)
    }

    /// How many Flows that waiters which left knew of nobody was told of yet.
    pub(super) fn untold(&self) -> usize {
        self.board.untold()
    }

    pub(super) fn fire(&mut self, seconds: u64) -> Result<Vec<(usize, Wake)>, String> {
        self.board.fire(self.at(seconds));
        take_log(&self.log)
    }
}

fn in_partition(name: &str) -> Arrival {
    arrival(TYPE, ArrivalPartition::from_bytes(name.as_bytes()), 1)
}

/// The arrival of a Flow of partition `name`, which no claim saw yet.
pub(super) fn told(name: &str) -> Woken {
    Woken {
        arrival: Arc::new(in_partition(name)),
        before: u64::MAX,
    }
}

/// `wake` as [`told`] says it: who parked since is another test's.
fn unseen(wake: Wake) -> Wake {
    match wake {
        Wake::Arrived(woken) => Wake::Arrived(Woken {
            before: u64::MAX,
            ..woken
        }),
        other => other,
    }
}

/// Whether a claim woken for a Flow of partition `name` leaves it to others by
/// ending with `taken`.
fn leaves(name: &str, taken: &[(&[u8], &[u8], u8)], mixed: bool) -> bool {
    told(name).left_by(taken.iter().copied(), || mixed)
}

#[test]
fn a_wake_is_passed_on_unless_a_flow_like_it_was_taken() {
    let own: (&[u8], &[u8], u8) = (b"a", b"queued", 0);
    let other: (&[u8], &[u8], u8) = (b"b", b"queued", 0);
    let others: [(&[u8], &[u8], u8); 4] = [
        other,
        (b"a", b"ready", 0),
        (b"a", b"queued", 2),
        (b"__flow_auto__:7", b"queued", 0),
    ];
    assert!(!leaves("a", &[own], true));
    assert!(leaves("a", &others, true));
    assert!(!leaves("a", &[other, own], true));
    assert!(!leaves("__flow_auto__:1", &others, true));
    assert!(leaves("__flow_auto__:1", &[own], true));
}

#[test]
fn a_claim_that_ends_with_nothing_passes_its_wake_on() {
    assert!(leaves("a", &[], true));
    assert!(leaves("a", &[], false));
}

/// Whoever was woken for the other Flow can take this one; nobody was for one
/// reclaimed.
#[test]
fn among_claims_of_the_same_work_a_wake_stays_with_who_took_any() {
    let other: (&[u8], &[u8], u8) = (b"b", b"queued", 0);
    let lost: (&[u8], &[u8], u8) = (b"a", b"running", 0);
    assert!(!leaves("a", &[other], false));
    assert!(leaves("a", &[lost], false));
    assert!(!leaves("a", &[lost, other], false));
}

/// Whether claims for different work wait now, or did a while ago: one that no
/// longer waits may still be about to claim.
#[test]
fn claims_for_different_work_count_while_they_wait_and_a_while_after() -> Result<(), String> {
    let mut fixture = Fixture::new();
    let mixed = |fixture: &Fixture, seconds| fixture.epochs.mixed(TYPE, fixture.at(seconds));
    for id in 0..2 {
        fixture.park(id, |_| {});
    }
    assert_eq!(fixture.arrive("a")?, [(0, Wake::Arrived(told("a")))]);
    assert!(!mixed(&fixture, 0));
    fixture.park(2, |entry| {
        entry.takes = 7;
        entry.scope = PartitionScope::Listed(Arc::from([Partition::Named(b"b".to_vec())]));
    });
    assert!(mixed(&fixture, 86_400));
    assert_eq!(fixture.arrive("a")?, [(1, Wake::Arrived(told("a")))]);
    assert_eq!(fixture.arrive("b")?, [(2, Wake::Arrived(told("b")))]);
    assert!(mixed(&fixture, 60));
    assert!(!mixed(&fixture, 86_400));
    Ok(())
}

/// It is woken beside the one whose Flow it is, not in its place.
#[test]
fn a_claim_woken_on_a_guess_has_nothing_to_pass_on() -> Result<(), String> {
    let mut fixture = Fixture::new();
    fixture.park(0, |entry| {
        entry.scope = PartitionScope::Listed(Arc::from([Partition::Auto(3)]));
    });
    fixture.park(1, |entry| entry.custom_clock = true);
    fixture.park(2, |entry| entry.running_only = true);
    assert_eq!(
        fixture.arrive("__flow_auto__:9")?,
        [(0, Wake::Retry), (1, Wake::Retry), (2, Wake::Retry)]
    );
    Ok(())
}

#[test]
fn the_arrival_goes_with_the_time_it_told_of() -> Result<(), String> {
    let mut fixture = Fixture::new();
    let (deadline, due) = (fixture.at(1), fixture.at(5));
    fixture.park(0, |entry| {
        (entry.due, entry.woken) = (Some(due), Some(told("a")));
    });
    assert_eq!(fixture.fire(5)?, [(0, Wake::Arrived(told("a")))]);
    fixture.park(1, |entry| {
        (entry.deadline, entry.due) = (Some(deadline), Some(due));
        entry.woken = Some(told("b"));
    });
    fixture.park(2, |_| {});
    assert_eq!(fixture.fire(1)?, [(1, Wake::Expired)]);
    assert_eq!(fixture.fire(5)?, [(2, Wake::Arrived(told("b")))]);
    Ok(())
}

/// A claim whose time ends as the Flow it knows of falls due does not look.
#[test]
fn a_claim_that_ends_as_its_flow_falls_due_hands_it_on() -> Result<(), String> {
    let mut fixture = Fixture::new();
    let end = fixture.at(5);
    fixture.park(0, |entry| {
        (entry.deadline, entry.due) = (Some(end), Some(end));
    });
    fixture.park(1, |_| {});
    assert_eq!(fixture.fire(5)?, [(0, Wake::Expired), (1, Wake::Retry)]);
    Ok(())
}

/// One whose worker is lost goes to a claim that takes over, whatever state it
/// ran from; the others are not woken.
#[test]
fn a_lost_flow_wakes_one_claim_that_takes_it_over() -> Result<(), String> {
    let mut fixture = Fixture::new();
    fixture.park(0, |entry| entry.reclaims = false);
    fixture.park(1, |entry| entry.priority = Some(1));
    fixture.park(2, |entry| entry.states = vec![b"review".to_vec()]);
    fixture.park(3, |entry| {
        entry.states = vec![b"running".to_vec()];
        entry.running_only = true;
    });
    fixture.park(4, |_| {});
    let lost = Arrival {
        state: b"running".to_vec(),
        lost: true,
        ..in_partition("a")
    };
    let told = Woken {
        arrival: Arc::new(lost.clone()),
        before: u64::MAX,
    };
    for id in 2..5 {
        fixture
            .board
            .arrived(std::slice::from_ref(&lost), fixture.t0);
        let woken = take_log(&fixture.log)?;
        assert_eq!(woken, [(id, Wake::Arrived(told.clone()))]);
    }
    fixture.board.arrived(&[lost], fixture.t0);
    assert_eq!(take_log(&fixture.log)?, []);
    // Its shard may not have told of a lost Flow taken, so whoever takes one
    // wakes the next, also for one just like this. For one that was due,
    // somebody else was woken.
    let taken: (&[u8], &[u8], u8) = (b"a", b"running", 0);
    let other: (&[u8], &[u8], u8) = (b"b", b"running", 0);
    let due: (&[u8], &[u8], u8) = (b"a", b"queued", 0);
    for mixed in [false, true] {
        assert!(told.left_by([taken], || mixed));
        assert_eq!(told.left_by([taken, due], || mixed), mixed);
    }
    assert!(told.left_by([other], || false));
    Ok(())
}
