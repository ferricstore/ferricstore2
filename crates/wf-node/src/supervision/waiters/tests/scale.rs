//! Scaling tests for partition-indexed waiter queues, sharded arrival epochs,
//! and O(1) quiet-tick cancellation skips.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use wf_application::commands::queue::{Cancellation, Partition};

use super::super::board::Board;
use super::super::epochs::EpochTable;
use super::super::model::{PartitionScope, Wake};
use super::super::{ArrivalPartition, BucketMask, Waiters};
use super::{Log, arrival, parked_entry, take_log};

#[test]
fn named_partition_arrivals_preserve_fifo_with_any_and_skip_unrelated_tenants() -> Result<(), String>
{
    let epochs = EpochTable::new();
    let mut board = Board::new(epochs.clone());
    let log: Log = Arc::new(Mutex::new(Vec::new()));
    let now = Instant::now();
    let epoch = epochs.epoch_for(b"multi");

    for tenant in 0..4_000_usize {
        let name = format!("other-{tenant}").into_bytes();
        let scope = PartitionScope::Listed(Arc::from([Partition::Named(name)]));
        board.park(
            parked_entry(10_000 + tenant, b"multi", scope, epoch, &log),
            now,
        );
    }
    let hot = || PartitionScope::Listed(Arc::from([Partition::Named(b"hot".to_vec())]));
    board.park(parked_entry(1, b"multi", hot(), epoch, &log), now);
    board.park(
        parked_entry(2, b"multi", PartitionScope::Any, epoch, &log),
        now,
    );
    board.park(parked_entry(3, b"multi", hot(), epoch, &log), now);
    board.park(
        parked_entry(4, b"multi", PartitionScope::Auto, epoch, &log),
        now,
    );

    let started = Instant::now();
    for _ in 0..3 {
        board.arrived(
            &[arrival(
                b"multi",
                ArrivalPartition::Named(b"hot".to_vec()),
                1,
            )],
            now,
        );
    }
    assert!(started.elapsed() < Duration::from_millis(50));
    assert_eq!(
        take_log(&log)?,
        vec![(1, Wake::Retry), (2, Wake::Retry), (3, Wake::Retry)]
    );
    board.arrived(&[arrival(b"multi", ArrivalPartition::Auto, 1)], now);
    assert_eq!(take_log(&log)?, vec![(4, Wake::Retry)]);
    board.stop_all();
    Ok(())
}

#[test]
fn sharded_epoch_table_detects_bump_from_any_shard_and_quiet_cancel_is_fast() -> Result<(), String>
{
    let epochs = EpochTable::with_shards(16);
    let initial = epochs.epoch_for(b"jobs");
    let mut mask = BucketMask::default();
    mask.insert(Waiters::bucket_for(b"jobs"));
    let _ = epochs.bump_and_parked(11, mask);
    assert_eq!(epochs.epoch_for(b"jobs"), initial.wrapping_add(1));

    let mut board = Board::new(epochs.clone());
    let log: Log = Arc::new(Mutex::new(Vec::new()));
    let now = Instant::now();
    let epoch = epochs.epoch_for(b"quiet");
    let target = Cancellation::new();
    for id in 0..5_000_usize {
        let mut entry = parked_entry(id, b"quiet", PartitionScope::Auto, epoch, &log);
        entry.cancellation = Some(if id == 4_200 {
            target.clone()
        } else {
            Cancellation::new()
        });
        board.park(entry, now);
    }
    // Prime once, then 200 quiet ticks should skip the O(N) scan completely.
    board.cancelled(now);
    let started = Instant::now();
    for _ in 0..200 {
        board.cancelled(now);
    }
    assert!(started.elapsed() < Duration::from_millis(50));
    assert_eq!(take_log(&log)?, Vec::new());

    target.cancel();
    board.cancelled(now);
    assert_eq!(take_log(&log)?, vec![(4_200, Wake::Cancelled)]);
    board.stop_all();
    Ok(())
}
