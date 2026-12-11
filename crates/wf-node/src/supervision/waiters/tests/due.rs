//! Due-timer hand-over between parked waiters: a departing waiter passes an
//! unexpired `due` time to a remaining compatible waiter.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use wf_application::commands::queue::Partition;

use super::super::ArrivalPartition;
use super::super::board::Board;
use super::super::epochs::EpochTable;
use super::super::model::{PartitionScope, Wake};
use super::{Log, arrival, parked_entry, take_log};

#[test]
fn departing_waiter_propagates_future_due_timer() -> Result<(), String> {
    let epochs = EpochTable::new();
    let mut board = Board::new(epochs.clone());
    let log: Log = Arc::new(Mutex::new(Vec::new()));
    let t0 = Instant::now();
    let epoch = epochs.epoch_for(b"delayed");
    let mut first = parked_entry(1, b"delayed", PartitionScope::Auto, epoch, &log);
    first.deadline = Some(t0 + Duration::from_secs(1));
    first.due = Some(t0 + Duration::from_secs(5));
    board.park(first, t0);
    let mut second = parked_entry(2, b"delayed", PartitionScope::Auto, epoch, &log);
    second.deadline = Some(t0 + Duration::from_secs(10));
    board.park(second, t0);

    board.fire(t0 + Duration::from_secs(2));
    assert_eq!(take_log(&log)?, vec![(1, Wake::Expired)]);
    board.fire(t0 + Duration::from_secs(5));
    assert_eq!(take_log(&log)?, vec![(2, Wake::Retry)]);
    Ok(())
}

/// A waiter holding the only `due` timer for a scheduled Flow that an
/// arrival elsewhere wakes must hand that timer on: the woken claim may take
/// the arrival and never park again, and a waiter it skipped past (here one
/// listening to the scheduled Flow's partition only) would otherwise stay
/// parked past the due time, forever for a push subscription.
#[test]
fn retry_woken_waiter_hands_its_due_timer_to_a_remaining_waiter() -> Result<(), String> {
    let epochs = EpochTable::new();
    let mut board = Board::new(epochs.clone());
    let log: Log = Arc::new(Mutex::new(Vec::new()));
    let t0 = Instant::now();
    let epoch = epochs.epoch_for(b"jobs");
    let listed = || PartitionScope::Listed(Arc::from([Partition::Named(b"p1".to_vec())]));
    board.park(
        parked_entry(1, b"jobs", PartitionScope::Any, epoch, &log),
        t0,
    );
    board.park(parked_entry(2, b"jobs", listed(), epoch, &log), t0);

    // A Flow scheduled in p1 for later wakes the head (1), which finds nothing
    // due yet and parks again holding that due time.
    board.arrived(
        &[arrival(b"jobs", ArrivalPartition::Named(b"p1".to_vec()), 1)],
        t0,
    );
    assert_eq!(take_log(&log)?, vec![(1, Wake::Retry)]);
    let due = t0 + Duration::from_secs(5);
    let mut holder = parked_entry(1, b"jobs", PartitionScope::Any, epoch, &log);
    holder.due = Some(due);
    board.park(holder, t0);

    // A Flow due now in p2 skips 2 and wakes 1, which takes it and leaves.
    board.arrived(
        &[arrival(b"jobs", ArrivalPartition::Named(b"p2".to_vec()), 1)],
        t0,
    );
    assert_eq!(take_log(&log)?, vec![(1, Wake::Retry)]);

    assert_eq!(board.next_timer(), Some(due));
    board.fire(due);
    assert_eq!(take_log(&log)?, vec![(2, Wake::Retry)]);
    board.stop_all();
    Ok(())
}
