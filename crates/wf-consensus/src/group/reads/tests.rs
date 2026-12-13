use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::time::Instant as TokioInstant;

use super::apply::{self, AppliedSource, PendingApply, WaitFut};
use super::coalesce::{ReadIndexCoalescer, RoundOutcome};
use super::{Current, read_option};

struct WatchApplied(watch::Receiver<u64>);

impl AppliedSource for WatchApplied {
    fn current(&self) -> u64 {
        *self.0.borrow()
    }

    fn wait_change(mut self) -> WaitFut<Self> {
        Box::pin(async move {
            self.0.changed().await.ok()?;
            let applied = self.current();
            Some((applied, self))
        })
    }
}

async fn run_gated_round(
    entered: Arc<Notify>,
    release: Arc<Notify>,
    outcome: RoundOutcome,
) -> RoundOutcome {
    entered.notify_one();
    release.notified().await;
    outcome
}

fn two_round_coalescer(
    started: Arc<AtomicUsize>,
    g1: (Arc<Notify>, Arc<Notify>, RoundOutcome),
    g2: Option<(Arc<Notify>, Arc<Notify>)>,
    second_outcome: RoundOutcome,
) -> ReadIndexCoalescer {
    ReadIndexCoalescer::with_runner(Arc::new(move || {
        let call = started.fetch_add(1, Ordering::AcqRel);
        if call == 0 {
            return Box::pin(run_gated_round(
                Arc::clone(&g1.0),
                Arc::clone(&g1.1),
                g1.2.clone(),
            ));
        }
        let outcome = second_outcome.clone();
        match &g2 {
            Some((e, r)) => Box::pin(run_gated_round(Arc::clone(e), Arc::clone(r), outcome)),
            None => Box::pin(async move { outcome }),
        }
    }))
}

fn current_oneshot() -> (Current, oneshot::Receiver<bool>) {
    let (tx, rx) = oneshot::channel();
    let cb: Current = Box::new(move |ok| {
        let _sent = tx.send(ok);
    });
    (cb, rx)
}

fn run_async<F: Future<Output = ()>>(fut: F) -> Result<(), String> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?;
    rt.block_on(fut);
    Ok(())
}

#[test]
fn coalescer_strictly_defers_arrivals_during_inflight_to_next_round() -> Result<(), String> {
    run_async(async {
        // Gate 1 holds Round 1 in flight; Gate 2 holds Round 2 in flight.
        let started = Arc::new(AtomicUsize::new(0));
        let gate1_entered = Arc::new(Notify::new());
        let gate1_release = Arc::new(Notify::new());
        let gate2_entered = Arc::new(Notify::new());
        let gate2_release = Arc::new(Notify::new());

        let coalescer = two_round_coalescer(
            Arc::clone(&started),
            (
                Arc::clone(&gate1_entered),
                Arc::clone(&gate1_release),
                Ok(10),
            ),
            Some((Arc::clone(&gate2_entered), Arc::clone(&gate2_release))),
            Ok(11),
        );

        // Caller A starts Round 1.
        let c_a = coalescer.clone();
        let task_a = tokio::spawn(async move { c_a.read_index().await });
        gate1_entered.notified().await;
        assert_eq!(started.load(Ordering::Acquire), 1);

        // Simulate a write committing at index 11 while Round 1 is in flight, then
        // Callers B and C arrive. Neither may piggyback on Round 1 (index 10).
        let (id_b, mut rx_b) = coalescer.join();
        let (id_c, mut rx_c) = coalescer.join();
        assert_eq!(id_b, id_c);
        assert_eq!(started.load(Ordering::Acquire), 1);

        // Release Round 1: A gets 10; B and C stay pending while Round 2 starts.
        gate1_release.notify_one();
        assert_eq!(task_a.await.ok(), Some(Ok(10)));
        gate2_entered.notified().await;
        assert_eq!(started.load(Ordering::Acquire), 2);
        assert!(rx_b.borrow().is_none());
        assert!(rx_c.borrow().is_none());

        // Release Round 2: both B and C receive 11 from the single Round 2.
        gate2_release.notify_one();
        let res_b = rx_b
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|v| v.clone());
        let res_c = rx_c
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|v| v.clone());
        assert_eq!(res_b, Some(Ok(11)));
        assert_eq!(res_c, Some(Ok(11)));
        assert_eq!(started.load(Ordering::Acquire), 2);
    })
}

#[test]
fn coalescer_propagates_quorum_loss_and_recovers_on_next_round() -> Result<(), String> {
    run_async(async {
        let calls = Arc::new(AtomicUsize::new(0));
        let gate1_entered = Arc::new(Notify::new());
        let gate1_release = Arc::new(Notify::new());

        let coalescer = two_round_coalescer(
            Arc::clone(&calls),
            (
                Arc::clone(&gate1_entered),
                Arc::clone(&gate1_release),
                Err("QuorumNotEnough".to_owned()),
            ),
            None,
            Ok(42),
        );

        let c_a = coalescer.clone();
        let task_a = tokio::spawn(async move { c_a.read_index().await });
        gate1_entered.notified().await;

        let c_b = coalescer.clone();
        let task_b = tokio::spawn(async move { c_b.read_index().await });
        tokio::task::yield_now().await;

        gate1_release.notify_one();
        assert_eq!(task_a.await.ok(), Some(Err("QuorumNotEnough".to_owned())));
        assert_eq!(task_b.await.ok(), Some(Ok(42)));
        assert_eq!(calls.load(Ordering::Acquire), 2);
    })
}

#[test]
fn coalescer_skips_next_round_when_all_waiters_dropped() -> Result<(), String> {
    run_async(async {
        let calls = Arc::new(AtomicUsize::new(0));
        let gate1_entered = Arc::new(Notify::new());
        let gate1_release = Arc::new(Notify::new());

        let coalescer = two_round_coalescer(
            Arc::clone(&calls),
            (
                Arc::clone(&gate1_entered),
                Arc::clone(&gate1_release),
                Ok(7),
            ),
            None,
            Ok(7),
        );

        let c_a = coalescer.clone();
        let task_a = tokio::spawn(async move { c_a.read_index().await });
        gate1_entered.notified().await;

        // Join `next` then drop the receiver before Round 1 completes.
        let (_, rx_dropped) = coalescer.join();
        drop(rx_dropped);

        gate1_release.notify_one();
        assert_eq!(task_a.await.ok(), Some(Ok(7)));
        tokio::task::yield_now().await;
        assert_eq!(calls.load(Ordering::Acquire), 1);

        // A later arrival starts cleanly since `in_flight` reset to false.
        assert_eq!(coalescer.read_index().await, Ok(7));
        assert_eq!(calls.load(Ordering::Acquire), 2);
    })
}

#[test]
fn apply_waiter_does_not_head_of_line_block_and_releases_in_index_order() -> Result<(), String> {
    run_async(async {
        let (applied_tx, applied_rx) = watch::channel(5_u64);
        let (tx, rx) = mpsc::unbounded_channel();
        let handle = tokio::spawn(apply::run(WatchApplied(applied_rx), rx));

        let far = TokioInstant::now() + Duration::from_secs(5);
        let (cb1, mut rx1) = current_oneshot();
        let (cb2, mut rx2) = current_oneshot();
        let (cb3, mut rx3) = current_oneshot();
        let (cb_fast, rx_fast) = current_oneshot();

        // Index <= current applied releases immediately.
        let _sent = tx.send(PendingApply {
            index: 5,
            deadline: far,
            batch: vec![cb_fast],
        });
        assert_eq!(rx_fast.await.ok(), Some(true));

        // Submit 20 before 10 to prove 20 does not head-of-line block 10.
        let _sent = tx.send(PendingApply {
            index: 20,
            deadline: far,
            batch: vec![cb2],
        });
        let _sent = tx.send(PendingApply {
            index: 10,
            deadline: far,
            batch: vec![cb1],
        });
        let _sent = tx.send(PendingApply {
            index: 10,
            deadline: far,
            batch: vec![cb3],
        });
        tokio::task::yield_now().await;
        assert!(rx1.try_recv().is_err());
        assert!(rx2.try_recv().is_err());
        assert!(rx3.try_recv().is_err());

        let _sent = applied_tx.send(10);
        assert_eq!(rx1.await.ok(), Some(true));
        assert_eq!(rx3.await.ok(), Some(true));
        assert!(rx2.try_recv().is_err());

        let _sent = applied_tx.send(20);
        assert_eq!(rx2.await.ok(), Some(true));

        drop(tx);
        let _done = handle.await;
    })
}

#[test]
fn apply_waiter_expires_overdue_batch_without_failing_fresher_batch() -> Result<(), String> {
    run_async(async {
        let (applied_tx, applied_rx) = watch::channel(0_u64);
        let (tx, rx) = mpsc::unbounded_channel();
        let handle = tokio::spawn(apply::run(WatchApplied(applied_rx), rx));

        let now = TokioInstant::now();
        let (cb_short, rx_short) = current_oneshot();
        let (cb_long, mut rx_long) = current_oneshot();

        let _sent = tx.send(PendingApply {
            index: 100,
            deadline: now + Duration::from_millis(30),
            batch: vec![cb_short],
        });
        let _sent = tx.send(PendingApply {
            index: 100,
            deadline: now + Duration::from_secs(5),
            batch: vec![cb_long],
        });

        assert_eq!(rx_short.await.ok(), Some(false));
        assert!(rx_long.try_recv().is_err());

        let _sent = applied_tx.send(100);
        assert_eq!(rx_long.await.ok(), Some(true));

        drop(tx);
        let _done = handle.await;
    })
}

#[test]
fn read_option_stays_strict_read_index() {
    assert_eq!(
        format!("{:?}", read_option()),
        format!(
            "{:?}",
            openraft::LinearizerOption::from(openraft::ReadPolicy::ReadIndex)
        ),
    );
}
