//! An arrival wakes first the waiters that prefer its partition (ADR-050).

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use wf_application::commands::queue::{Cancellation, Partition, Preference};

use super::super::board::Board;
use super::super::epochs::EpochTable;
use super::super::model::{ArrivalPartition, Parked, PartitionScope, Wake};
use super::{Log, arrival, parked_entry, take_log};

/// A board, its wakes, and a claim of every partition by waiter `id` that
/// prefers `names`.
struct Fixture {
    board: Board,
    log: Log,
    epoch: u64,
    now: Instant,
}

impl Fixture {
    fn new() -> Self {
        let epochs = EpochTable::new();
        Self {
            board: Board::new(epochs.clone()),
            log: Arc::new(Mutex::new(Vec::new())),
            epoch: epochs.epoch_for(b"jobs"),
            now: Instant::now(),
        }
    }

    fn entry(&self, id: usize, scope: PartitionScope, names: &[&str]) -> Parked {
        let mut entry = parked_entry(id, b"jobs", scope, self.epoch, &self.log);
        entry.prefer = Some(Box::new(Preference {
            partitions: (names.iter())
                .map(|name| Partition::parse(name.as_bytes()))
                .collect(),
            window_ms: 60_000,
            from_ms: None,
        }));
        entry
    }

    fn park(&mut self, id: usize, names: &[&str]) {
        let entry = self.entry(id, PartitionScope::Any, names);
        self.board.park(entry, self.now);
    }

    /// The waiters `count` Flows of partition `name` wake, in order.
    fn woken(&mut self, name: &str, count: usize) -> Result<Vec<usize>, String> {
        let partition = ArrivalPartition::from_bytes(name.as_bytes());
        self.board
            .arrived(&[arrival(b"jobs", partition, count)], self.now);
        let log = take_log(&self.log)?;
        let id = |(id, wake)| (wake == Wake::Retry).then_some(id);
        let ids: Option<Vec<usize>> = log.into_iter().map(id).collect();
        ids.ok_or_else(|| "a waiter was woken for another reason".to_owned())
    }
}

#[test]
fn best_rank_first_then_longest_parked_then_the_others() -> Result<(), String> {
    let mut fixture = Fixture::new();
    fixture.park(0, &[]);
    fixture.park(1, &["b", "a"]);
    fixture.park(2, &["a"]);
    fixture.park(3, &["c"]);
    fixture.park(4, &["a", "b"]);
    assert_eq!(fixture.woken("a", 2)?, [2, 4]);
    assert_eq!(fixture.woken("a", 2)?, [1, 0]);
    // Nobody left prefers it: the longest parked takes it.
    fixture.park(5, &["b"]);
    assert_eq!(fixture.woken("d", 1)?, [3]);
    assert_eq!(fixture.woken("b", 3)?, [5]);
    Ok(())
}

#[test]
fn a_waiter_that_cannot_take_it_is_not_woken_for_what_it_prefers() -> Result<(), String> {
    let mut fixture = Fixture::new();
    let mut other_state = fixture.entry(0, PartitionScope::Any, &["a"]);
    other_state.states = vec![b"retrying".to_vec()];
    let mut urgent_only = fixture.entry(1, PartitionScope::Any, &["a"]);
    urgent_only.priority = Some(2);
    // The parser refuses a preference outside the scope.
    let listed = PartitionScope::Listed(Arc::from([Partition::parse(b"b")]));
    let elsewhere = fixture.entry(2, listed, &["a"]);
    let gone = Cancellation::new();
    let mut cancelled = fixture.entry(3, PartitionScope::Any, &["a"]);
    cancelled.cancellation = Some(gone.clone());
    for entry in [other_state, urgent_only, elsewhere, cancelled] {
        fixture.board.park(entry, fixture.now);
    }
    fixture.park(4, &["a"]);
    gone.cancel();
    let partition = ArrivalPartition::from_bytes(b"a");
    let now = fixture.now;
    fixture
        .board
        .arrived(&[arrival(b"jobs", partition, 1)], now);
    assert_eq!(
        take_log(&fixture.log)?,
        [(3, Wake::Cancelled), (4, Wake::Retry)]
    );
    assert_eq!(fixture.woken("a", 5)?, Vec::<usize>::new());
    Ok(())
}

#[test]
fn a_waiter_that_left_is_not_woken_again() -> Result<(), String> {
    let mut fixture = Fixture::new();
    // One names a partition twice, which only a program that embeds the node
    // can; one leaves by its timer.
    fixture.park(0, &["a", "b", "a"]);
    let mut timed = fixture.entry(1, PartitionScope::Any, &["a"]);
    timed.deadline = fixture.now.checked_add(Duration::from_millis(5));
    fixture.board.park(timed, fixture.now);
    fixture.park(2, &["b"]);
    fixture.park(3, &[]);
    let later = fixture.now + Duration::from_millis(5);
    fixture.board.fire(later);
    assert_eq!(take_log(&fixture.log)?, [(1, Wake::Expired)]);
    assert_eq!(fixture.woken("a", 1)?, [0]);
    assert_eq!(fixture.woken("b", 1)?, [2]);
    assert!(
        fixture.board.none_prefers(),
        "a waiter that left is still kept"
    );
    assert_eq!(fixture.woken("a", 2)?, [3]);
    Ok(())
}
