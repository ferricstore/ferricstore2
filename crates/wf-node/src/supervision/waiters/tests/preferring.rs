//! An arrival wakes first the waiters that prefer its partition (ADR-050).

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use wf_application::commands::queue::{
    Cancellation, ClaimFlows, ClaimGovernance, Partition, Preference,
};

use super::super::Woken;
use super::super::board::Board;
use super::super::epochs::EpochTable;
use super::super::model::{ArrivalPartition, Parked, PartitionScope, Wake};
use super::{Log, arrival, parked_entry, take_log};

mod states;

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
            states: Vec::new(),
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

fn governed_claim(scope: Option<&[u8]>, shard: Option<i64>) -> ClaimFlows {
    ClaimFlows {
        flow_type: b"jobs".to_vec(),
        states: vec![b"queued".to_vec()],
        worker: b"w".to_vec(),
        lease_ms: 1_000,
        limit: 1,
        priority: None,
        partitions: None,
        any_partition: true,
        prefer: None,
        reclaim: None,
        block_ms: Some(0),
        cancellation: None,
        now_ms: None,
        records: None,
        governance: ClaimGovernance {
            given: scope.is_some() || shard.is_some(),
            scope: scope.map(<[u8]>::to_vec),
            shard,
        },
    }
}

#[test]
fn takes_distinguishes_governance_shard_with_same_scope() {
    let make = |scope, shard| {
        Parked::for_claim(
            &governed_claim(scope, shard),
            None,
            0,
            (None, None, None),
            Box::new(|_| {}),
        )
        .takes
    };
    let first_shard = make(Some(b"limit"), Some(0));
    let first_again = make(Some(b"limit"), Some(0));
    let second_shard = make(Some(b"limit"), Some(1));
    let no_shard = make(Some(b"limit"), None);
    assert_eq!(first_shard, first_again);
    assert_ne!(first_shard, second_shard);
    assert_ne!(first_shard, no_shard);
    assert_ne!(second_shard, no_shard);
}

#[test]
fn find_untold_bounds_scan_across_many_non_matching_waiters() -> Result<(), String> {
    type ScanResult = Result<(Option<Instant>, Vec<(usize, Wake)>), String>;
    let run = |non_matching: usize| -> ScanResult {
        let mut fixture = Fixture::new();
        let t0 = fixture.now;
        let due = t0 + Duration::from_secs(5);
        let arr = arrival(b"jobs", ArrivalPartition::Named(b"a".to_vec()), 1);
        let mut departing =
            parked_entry(0, b"jobs", PartitionScope::Any, fixture.epoch, &fixture.log);
        departing.deadline = Some(t0 + Duration::from_secs(1));
        departing.due = Some(due);
        departing.woken = Some(Woken {
            arrival: Arc::new(arr),
        });
        fixture.board.park(departing, t0);
        for id in 1..=non_matching {
            let mut skip = parked_entry(
                id,
                b"jobs",
                PartitionScope::Any,
                fixture.epoch,
                &fixture.log,
            );
            skip.states = vec![b"other".to_vec()];
            fixture.board.park(skip, t0);
        }
        let target = parked_entry(
            9_999,
            b"jobs",
            PartitionScope::Any,
            fixture.epoch,
            &fixture.log,
        );
        fixture.board.park(target, t0);
        fixture.board.fire(t0 + Duration::from_secs(1));
        let _ = take_log(&fixture.log)?;
        let next = fixture.board.next_timer();
        fixture.board.fire(due);
        let woken = take_log(&fixture.log)?;
        fixture.board.stop_all();
        Ok((next, woken))
    };

    let (capped_timer, capped_woken) = run(300)?;
    assert_eq!(capped_timer, None);
    assert_eq!(capped_woken, Vec::new());

    let (handed_timer, handed_woken) = run(10)?;
    assert!(handed_timer.is_some());
    assert_eq!(handed_woken, vec![(9_999, Wake::Retry)]);
    Ok(())
}

#[test]
fn wake_preferring_skips_many_non_matching_and_wakes_matching_in_order() -> Result<(), String> {
    let mut fixture = Fixture::new();
    let first_cancel = Cancellation::new();
    let second_cancel = Cancellation::new();
    for id in 0..25_usize {
        let mut wrong_state = fixture.entry(id, PartitionScope::Any, &["a"]);
        wrong_state.states = vec![b"retrying".to_vec()];
        fixture.board.park(wrong_state, fixture.now);
    }
    let mut first_gone = fixture.entry(50, PartitionScope::Any, &["a"]);
    first_gone.cancellation = Some(first_cancel.clone());
    fixture.board.park(first_gone, fixture.now);
    let mut second_gone = fixture.entry(51, PartitionScope::Any, &["b", "a"]);
    second_gone.cancellation = Some(second_cancel.clone());
    fixture.board.park(second_gone, fixture.now);
    fixture.park(100, &["b", "a"]);
    for id in 25..50_usize {
        let mut wrong_prio = fixture.entry(id, PartitionScope::Any, &["a"]);
        wrong_prio.priority = Some(2);
        fixture.board.park(wrong_prio, fixture.now);
    }
    fixture.park(101, &["a"]);
    fixture.park(102, &["a", "b"]);
    first_cancel.cancel();
    second_cancel.cancel();

    let part = ArrivalPartition::from_bytes(b"a");
    let now = fixture.now;
    fixture.board.arrived(&[arrival(b"jobs", part, 3)], now);
    assert_eq!(
        take_log(&fixture.log)?,
        vec![
            (50, Wake::Cancelled),
            (101, Wake::Retry),
            (102, Wake::Retry),
            (51, Wake::Cancelled),
            (100, Wake::Retry),
        ]
    );
    Ok(())
}
