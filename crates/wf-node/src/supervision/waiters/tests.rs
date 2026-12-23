//! Unit tests for bucketed arrival epochs, O(1) FIFO waiter queues, counted
//! wakeups, partition-filter budget isolation, extraction, and
//! [`ShardSummary`] cache-line separation; due propagation is in [`due`].

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use wf_application::commands::queue::{Cancellation, Partition};

use super::super::shard::ShardSummary;
use super::super::shard::command::RoundLog;
use super::board::Board;
use super::epochs::EpochTable;
use super::model::{PartitionScope, Wake};
use super::{
    Arrival, ArrivalCoalescer, ArrivalPartition, BucketMask, Parked, Waiters, arrival_buckets,
    arrivals_for,
};

mod due;
mod preferring;
mod scale;

type Log = Arc<Mutex<Vec<(usize, Wake)>>>;

/// A wake by an arrival as the retry it is.
fn plain(wake: Wake) -> Wake {
    match wake {
        Wake::Arrived(_) => Wake::Retry,
        other => other,
    }
}

fn parked_entry(
    id: usize,
    flow_type: &[u8],
    scope: PartitionScope,
    epoch: u64,
    log: &Log,
) -> Parked {
    let log = Arc::clone(log);
    Parked {
        flow_type: flow_type.to_vec(),
        states: vec![b"queued".to_vec()],
        priority: None,
        scope,
        prefer: None,
        custom_clock: false,
        running_only: false,
        epoch,
        deadline: None,
        due: None,
        tag: 0,
        cancellation: None,
        resume: Box::new(move |wake| {
            if let Ok(mut guard) = log.lock() {
                guard.push((id, plain(wake)));
            }
        }),
    }
}

fn take_log(log: &Log) -> Result<Vec<(usize, Wake)>, String> {
    let mut guard = log.lock().map_err(|_| "poisoned log".to_owned())?;
    Ok(std::mem::take(&mut *guard))
}

fn arrival(flow_type: &[u8], partition: ArrivalPartition, count: usize) -> Arrival {
    Arrival {
        flow_type: flow_type.to_vec(),
        state: b"queued".to_vec(),
        priority: 0,
        partition,
        count,
    }
}

#[test]
fn counted_wakeups_wake_exact_count_in_fifo_order() -> Result<(), String> {
    let epochs = EpochTable::new();
    let mut board = Board::new(epochs.clone());
    let log: Log = Arc::new(Mutex::new(Vec::new()));
    let now = Instant::now();
    let epoch = epochs.epoch_for(b"jobs");
    for id in 0..2_000 {
        board.park(
            parked_entry(id, b"jobs", PartitionScope::Auto, epoch, &log),
            now,
        );
    }

    board.arrived(&[arrival(b"jobs", ArrivalPartition::Auto, 1)], now);
    assert_eq!(take_log(&log)?, vec![(0, Wake::Retry)]);

    board.arrived(&[arrival(b"jobs", ArrivalPartition::Auto, 5)], now);
    assert_eq!(
        take_log(&log)?,
        vec![
            (1, Wake::Retry),
            (2, Wake::Retry),
            (3, Wake::Retry),
            (4, Wake::Retry),
            (5, Wake::Retry),
        ]
    );

    // Re-park worker 0 at the tail; wave 3 wakes worker 6, proving FIFO rotation.
    board.park(
        parked_entry(0, b"jobs", PartitionScope::Auto, epoch, &log),
        now,
    );
    board.arrived(&[arrival(b"jobs", ArrivalPartition::Auto, 1)], now);
    assert_eq!(take_log(&log)?, vec![(6, Wake::Retry)]);

    board.stop_all();
    assert_eq!(take_log(&log)?.len(), 1_994);
    Ok(())
}

#[test]
fn cancelled_head_waiters_are_skipped_without_consuming_budget() -> Result<(), String> {
    let epochs = EpochTable::new();
    let mut board = Board::new(epochs.clone());
    let log: Log = Arc::new(Mutex::new(Vec::new()));
    let now = Instant::now();
    let epoch = epochs.epoch_for(b"jobs");
    let cancels: Vec<Cancellation> = (0..10).map(|_| Cancellation::new()).collect();
    for (id, cancel) in cancels.iter().enumerate() {
        let mut entry = parked_entry(id, b"jobs", PartitionScope::Any, epoch, &log);
        entry.cancellation = Some(cancel.clone());
        board.park(entry, now);
    }
    for cancel in cancels.iter().take(5) {
        cancel.cancel();
    }

    board.arrived(&[arrival(b"jobs", ArrivalPartition::Auto, 1)], now);
    assert_eq!(
        take_log(&log)?,
        vec![
            (0, Wake::Cancelled),
            (1, Wake::Cancelled),
            (2, Wake::Cancelled),
            (3, Wake::Cancelled),
            (4, Wake::Cancelled),
            (5, Wake::Retry),
        ]
    );

    board.stop_all();
    assert_eq!(take_log(&log)?.len(), 4);
    Ok(())
}

#[test]
fn partition_filtered_waiter_never_steals_unfiltered_budget() -> Result<(), String> {
    let epochs = EpochTable::new();
    let mut board = Board::new(epochs.clone());
    let log: Log = Arc::new(Mutex::new(Vec::new()));
    let now = Instant::now();
    let epoch = epochs.epoch_for(b"jobs");
    let scopes = [
        (0, PartitionScope::Listed(Arc::from([Partition::Auto(42)]))),
        (1, PartitionScope::Auto),
        (2, PartitionScope::Any),
    ];
    for (id, scope) in scopes {
        board.park(parked_entry(id, b"jobs", scope, epoch, &log), now);
    }
    let mut custom = parked_entry(3, b"jobs", PartitionScope::Auto, epoch, &log);
    custom.custom_clock = true;
    board.park(custom, now);

    // Conservative Auto(42) and custom_clock wake without consuming budget; Auto(1) spends it.
    board.arrived(&[arrival(b"jobs", ArrivalPartition::Auto, 1)], now);
    assert_eq!(
        take_log(&log)?,
        vec![(0, Wake::Retry), (1, Wake::Retry), (3, Wake::Retry)]
    );

    // Named-partition arrival skips non-matching Listed waiters and counts matching ones.
    let named_epoch = epochs.epoch_for(b"named");
    for id in 10..15 {
        let name = if id == 10 { b"other" } else { b"ten_a" };
        let scope = PartitionScope::Listed(Arc::from([Partition::Named(name.to_vec())]));
        board.park(parked_entry(id, b"named", scope, named_epoch, &log), now);
    }
    board.arrived(
        &[arrival(
            b"named",
            ArrivalPartition::Named(b"ten_a".to_vec()),
            1,
        )],
        now,
    );
    assert_eq!(take_log(&log)?, vec![(11, Wake::Retry)]);

    board.stop_all();
    Ok(())
}

#[test]
fn cross_queue_epoch_isolation_avoids_spurious_retries_and_allocations() -> Result<(), String> {
    assert_ne!(
        Waiters::bucket_for(b"idle_q"),
        Waiters::bucket_for(b"noisy_q")
    );
    let (sender, receiver) = mpsc::channel();
    let waiters = Waiters::new(sender, 4);
    let runner = waiters.clone();
    let handle = thread::spawn(move || runner.run(&receiver, &[]));

    let idle_epoch = waiters.epoch_for(b"idle_q");
    let noisy_calls = Arc::new(AtomicUsize::new(0));
    let mut noisy_mask = BucketMask::default();
    noisy_mask.insert(Waiters::bucket_for(b"noisy_q"));

    let noisy_waiters = waiters.clone();
    let calls = Arc::clone(&noisy_calls);
    let spammer = thread::spawn(move || {
        for _ in 0..1_000 {
            noisy_waiters.arrived_buckets(noisy_mask, |_| {
                calls.fetch_add(1, Ordering::Relaxed);
                vec![arrival(b"noisy_q", ArrivalPartition::Auto, 1)]
            });
        }
    });
    spammer
        .join()
        .map_err(|_| "noisy producer panicked".to_owned())?;
    assert_eq!(noisy_calls.load(Ordering::Relaxed), 0);

    let (wake_tx, wake_rx) = mpsc::channel();
    waiters.park(Parked {
        flow_type: b"idle_q".to_vec(),
        states: vec![b"queued".to_vec()],
        priority: None,
        scope: PartitionScope::Auto,
        prefer: None,
        custom_clock: false,
        running_only: false,
        epoch: idle_epoch,
        deadline: None,
        due: None,
        tag: 0,
        cancellation: None,
        resume: Box::new(move |wake| {
            let _sent = wake_tx.send(wake);
        }),
    });
    assert!(wake_rx.recv_timeout(Duration::from_millis(60)).is_err());

    let mut idle_mask = BucketMask::default();
    idle_mask.insert(Waiters::bucket_for(b"idle_q"));
    waiters.arrived_buckets(idle_mask, |_| {
        vec![arrival(b"idle_q", ArrivalPartition::Auto, 1)]
    });
    let wake = wake_rx
        .recv_timeout(Duration::from_secs(2))
        .map_err(|_| "idle_q waiter did not wake".to_owned())?;
    assert_eq!(plain(wake), Wake::Retry);

    waiters.stop();
    handle
        .join()
        .map_err(|_| "waiter thread panicked".to_owned())?;
    Ok(())
}

#[test]
fn ten_thousand_waiters_cancel_and_wake_in_linear_time() -> Result<(), String> {
    let epochs = EpochTable::new();
    let mut board = Board::new(epochs.clone());
    let log: Log = Arc::new(Mutex::new(Vec::new()));
    let now = Instant::now();
    let epoch = epochs.epoch_for(b"stress");
    let started = Instant::now();

    let mut cancels = Vec::with_capacity(5_000);
    for id in 0..10_000 {
        let mut entry = parked_entry(id, b"stress", PartitionScope::Auto, epoch, &log);
        if id % 2 == 0 {
            let flag = Cancellation::new();
            cancels.push(flag.clone());
            entry.cancellation = Some(flag);
        }
        board.park(entry, now);
    }
    for cancel in &cancels {
        cancel.cancel();
    }
    board.cancelled(now);
    let cancelled = take_log(&log)?;
    assert_eq!(cancelled.len(), 5_000);
    assert!(cancelled.iter().all(|(_, wake)| *wake == Wake::Cancelled));

    for _ in 0..50 {
        board.arrived(&[arrival(b"stress", ArrivalPartition::Auto, 100)], now);
    }
    let woken = take_log(&log)?;
    assert_eq!(woken.len(), 5_000);
    assert!(woken.iter().all(|(_, wake)| *wake == Wake::Retry));
    assert!(started.elapsed() < Duration::from_secs(2));
    Ok(())
}

#[test]
fn a_wake_is_passed_on_when_only_other_flows_were_taken() {
    let named = arrival(b"jobs", ArrivalPartition::Named(b"a".to_vec()), 3);
    let own: (&[u8], &[u8], u8) = (b"a", b"queued", 0);
    let others: [(&[u8], &[u8], u8); 4] = [
        (b"b", b"queued", 0),
        (b"a", b"ready", 0),
        (b"a", b"queued", 2),
        (b"__flow_auto__:7", b"queued", 0),
    ];
    assert!(
        !named.left_by([]),
        "a claim that found nothing found it gone"
    );
    assert!(!named.left_by([own]));
    assert!(named.left_by(others));
    assert!(!named.left_by(others.into_iter().chain([own])));
    let auto = arrival(b"jobs", ArrivalPartition::Auto, 1);
    assert!(!auto.left_by([(b"__flow_auto__:7".as_slice(), b"queued".as_slice(), 0)]));
    assert!(auto.left_by([own]));
}

#[test]
fn shard_summary_separates_backlog_onto_its_own_cache_line() {
    assert!(std::mem::offset_of!(ShardSummary, ready) < 64);
    assert!(std::mem::offset_of!(ShardSummary, leased) < 64);
    assert!(std::mem::offset_of!(ShardSummary, expiry) < 64);
    assert!(std::mem::offset_of!(ShardSummary, priority_mask) < 64);
    assert!(std::mem::offset_of!(ShardSummary, backlog) >= 64);
    assert!(std::mem::align_of::<ShardSummary>() >= 64);
    assert!(std::mem::size_of::<ShardSummary>() >= 128);
}

#[test]
fn round_log_extracts_bucket_mask_and_counted_arrivals() {
    let mut log = RoundLog::default();
    let auto_a = Partition::Auto(1);
    let auto_b = Partition::Auto(99);
    let named = Partition::Named(b"tenant".to_vec());
    let shape = (b"jobs".as_slice(), b"queued".as_slice(), None, 1_u8);
    log.push_create_raw(10, &auto_a, b"f1", shape, None);
    log.push_create_raw(10, &auto_b, b"f2", shape, Some(b"p"));
    log.push_create_raw(10, &named, b"f3", shape, None);
    log.push_create_raw(10, &auto_a, b"f4", (b"other", b"queued", None, 0), None);
    log.push_claim_raw(11, &auto_a, b"f1", (b"queued", b"w", b"t"), 1_000, false);

    let touched = arrival_buckets(&log, &[]);
    assert!(touched.contains(Waiters::bucket_for(b"jobs")));
    assert!(touched.contains(Waiters::bucket_for(b"other")));

    let mut only_jobs = BucketMask::default();
    only_jobs.insert(Waiters::bucket_for(b"jobs"));
    let extracted = arrivals_for(&log, Vec::new(), only_jobs);
    assert_eq!(
        extracted,
        vec![
            Arrival {
                flow_type: b"jobs".to_vec(),
                state: b"queued".to_vec(),
                priority: 1,
                partition: ArrivalPartition::Auto,
                count: 2,
            },
            Arrival {
                flow_type: b"jobs".to_vec(),
                state: b"queued".to_vec(),
                priority: 1,
                partition: ArrivalPartition::Named(b"tenant".to_vec()),
                count: 1,
            },
        ]
    );
}

#[test]
fn coalescer_promotes_to_indexed_for_many_named_partitions() {
    let mut coalescer = ArrivalCoalescer::default();
    for round in 0..3_usize {
        for i in 0..512_usize {
            coalescer.push(Arrival {
                flow_type: b"jobs".to_vec(),
                state: b"step2".to_vec(),
                priority: 0,
                partition: ArrivalPartition::Named(format!("p-{i}").into_bytes()),
                count: round + 1,
            });
        }
    }
    let out = coalescer.into_vec();
    assert_eq!(out.len(), 512);
    assert!(out.iter().all(|item| item.count == 6));
}
