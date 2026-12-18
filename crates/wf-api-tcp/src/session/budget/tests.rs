use std::mem::offset_of;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Wake, Waker};
use std::time::Duration;

use super::super::{Connections, InFlight};
use super::pool::AtomicPermitPool;
use super::{ConnBudget, Node};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

#[test]
fn node_inbound_and_outbound_live_on_distinct_cache_lines() {
    let diff = offset_of!(Node, inbound).abs_diff(offset_of!(Node, outbound));
    assert!(
        diff >= 64,
        "inbound and outbound share a cache line (offset diff {diff})"
    );
}

#[test]
fn conn_budget_inbound_and_outbound_live_on_distinct_cache_lines() {
    let diff = offset_of!(ConnBudget, inbound).abs_diff(offset_of!(ConnBudget, outbound));
    assert!(
        diff >= 64,
        "ConnBudget inbound and outbound share a cache line (offset diff {diff})"
    );
}

async fn churn_pool(pool: Arc<AtomicPermitPool>, want: usize) {
    for _ in 0..200 {
        let permit = pool.acquire(want).await;
        tokio::task::yield_now().await;
        drop(permit);
    }
}

#[test]
fn atomic_permit_pool_wakes_contended_waiters_and_conserves_on_cancel() -> TestResult {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_time()
        .build()?;
    runtime.block_on(async {
        let pool = Arc::new(AtomicPermitPool::new(16));
        let mut tasks = Vec::new();
        for task_id in 0_usize..16 {
            let want = (task_id % 4) + 1;
            tasks.push(tokio::spawn(churn_pool(Arc::clone(&pool), want)));
        }
        // Also cancel an actively waiting acquire midway to verify zero leaks.
        let held = pool.acquire(16).await;
        let waiter = tokio::spawn({
            let pool = Arc::clone(&pool);
            async move {
                let _p = pool.acquire(8).await;
            }
        });
        tokio::task::yield_now().await;
        waiter.abort();
        let _aborted = waiter.await;
        drop(held);

        for task in tasks {
            tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .map_err(|_| "AtomicPermitPool waiter timed out")??;
        }
        assert_eq!(pool.available(), 16);
        Ok(())
    })
}

#[test]
fn small_limits_use_exact_direct_mode_and_enforce_bounds() -> TestResult {
    let guards = Connections {
        node_inbound_bytes: 16,
        node_outbound_bytes: 16,
        max_outbound_bytes: 64,
        ..Connections::default()
    };
    let node = Node::new(&guards);
    assert_eq!(node.inbound.chunk, 0);
    assert_eq!(node.outbound.chunk, 0);

    let budget = ConnBudget::new(InFlight::default(), guards, Arc::clone(&node));
    let permits = budget.try_admit(16).ok_or("expected 16-byte admit")?;
    assert_eq!(node.inbound.semaphore.available_permits(), 0);
    assert!(budget.try_admit(1).is_none());

    let held = permits.charge(16).ok_or("expected 16-byte outbound")?;
    assert_eq!(node.outbound.used.load(Ordering::Acquire), 16);
    assert!(budget.charge_outbound(1).is_none());
    assert!(budget.is_closing());
    drop(held);
    assert_eq!(node.outbound.used.load(Ordering::Acquire), 0);
    assert_eq!(node.inbound.semaphore.available_permits(), 16);
    Ok(())
}

#[test]
fn large_limits_amortize_global_ops_and_conserve_reserves_on_idle_and_drop() -> TestResult {
    let guards = Connections::default();
    let node = Node::new(&guards);
    let max_inbound = usize::try_from(guards.node_inbound_bytes)?;
    assert!(node.inbound.chunk >= 1024);
    assert!(node.outbound.chunk >= 1024);

    let budget = ConnBudget::new(InFlight::default(), guards, Arc::clone(&node));
    let first = budget.try_admit(200).ok_or("first admit")?;
    let mut held = first.charge(200).ok_or("first charge")?;
    let (r, cb, nb, ob) = held.take_all();
    budget.release_batch(r, cb, nb, ob);
    drop(held);

    let steady_inbound = node.inbound.semaphore.available_permits();
    let steady_outbound = node.outbound.used.load(Ordering::Acquire);
    assert_eq!(
        steady_inbound,
        max_inbound.saturating_sub(budget.inbound.inbound_chunk)
    );
    assert_eq!(steady_outbound, budget.outbound.outbound_chunk);

    // Steady-state requests hit local reserves with zero global atomic updates.
    for _ in 0..100 {
        let permits = budget.try_admit(200).ok_or("steady admit")?;
        let mut h = permits.charge(200).ok_or("steady charge")?;
        let (r, cb, nb, ob) = h.take_all();
        budget.release_batch(r, cb, nb, ob);
        assert_eq!(node.inbound.semaphore.available_permits(), steady_inbound);
        assert_eq!(node.outbound.used.load(Ordering::Acquire), steady_outbound);
    }

    budget.release_idle_reserves();
    assert_eq!(node.inbound.semaphore.available_permits(), max_inbound);
    assert_eq!(node.outbound.used.load(Ordering::Acquire), 0);

    // Re-populate local reserves and ensure Drop returns everything cleanly.
    let permits = budget.try_admit(200).ok_or("second admit")?;
    let held = permits.charge(200).ok_or("second charge")?;
    drop(held);
    drop(budget);
    assert_eq!(node.inbound.semaphore.available_permits(), max_inbound);
    assert_eq!(node.outbound.used.load(Ordering::Acquire), 0);
    Ok(())
}

#[test]
fn large_chunked_limits_enforce_global_ceiling_without_self_deadlock() -> TestResult {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    runtime.block_on(async {
        let guards = Connections {
            max: 4,
            node_inbound_bytes: 256 * 1024,
            node_outbound_bytes: 256 * 1024,
            max_outbound_bytes: 256 * 1024,
            ..Connections::default()
        };
        let node = Node::new(&guards);
        assert_eq!(node.inbound.chunk, 2048);
        assert_eq!(node.outbound.chunk, 2048);

        let c1 = ConnBudget::new(InFlight::default(), guards, Arc::clone(&node));
        let c2 = ConnBudget::new(InFlight::default(), guards, Arc::clone(&node));

        // Populate c1's local inbound reserve, then admit the ENTIRE node limit
        // on c1: must flush its own reserve instead of self-deadlocking.
        let warm = c1.try_admit(128).ok_or("warm admit")?;
        drop(warm);
        assert!(c1.inbound.local_inbound.load(Ordering::Acquire) > 0);
        let full = tokio::time::timeout(Duration::from_millis(200), c1.admit(256 * 1024))
            .await
            .map_err(|_| "self-deadlock on full-node admit")?
            .ok_or("full admit failed")?;
        assert!(c2.try_admit(1).is_none());
        drop(full);
        c1.release_idle_reserves();
        assert_eq!(node.inbound.semaphore.available_permits(), 256 * 1024);

        // Outbound ceiling enforced strictly across connections even with chunking.
        let held1 = c1
            .charge_outbound(256 * 1024 - 1024)
            .ok_or("c1 large outbound")?;
        let held2 = c2.charge_outbound(1024).ok_or("c2 exact remainder")?;
        assert!(c2.charge_outbound(1).is_none());
        assert!(c2.is_closing());
        drop(held2);
        drop(held1);
        drop(c2);
        drop(c1);
        assert_eq!(node.outbound.used.load(Ordering::Acquire), 0);
        assert_eq!(node.inbound.semaphore.available_permits(), 256 * 1024);
        Ok(())
    })
}

/// A frame waiting for node bytes keeps its place in line: a frame another
/// connection reads later must not take the bytes it waits for, or a large
/// frame can starve while smaller ones keep the node pool busy.
#[test]
fn a_waiting_node_admit_is_not_overtaken_by_later_frames() -> TestResult {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    runtime.block_on(async {
        let guards = Connections {
            node_inbound_bytes: 16,
            node_outbound_bytes: 16,
            max_outbound_bytes: 64,
            ..Connections::default()
        };
        let node = Node::new(&guards);
        let holder = ConnBudget::new(InFlight::default(), guards, Arc::clone(&node));
        let waiter = ConnBudget::new(InFlight::default(), guards, Arc::clone(&node));
        let later = ConnBudget::new(InFlight::default(), guards, Arc::clone(&node));
        let held = holder.try_admit(10).ok_or("holder admit")?;
        let pending = tokio::spawn(async move { waiter.admit(16).await.is_some() });
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        if later.try_admit(4).is_some() {
            return Err("a later frame took the bytes a waiting frame was owed".into());
        }
        drop(held);
        let admitted = tokio::time::timeout(Duration::from_secs(1), pending)
            .await
            .map_err(|_| "the waiting frame was never admitted")??;
        if !admitted {
            return Err("the waiting frame was refused".into());
        }
        Ok(())
    })
}

/// Counts how often the task it stands for was woken.
#[derive(Default)]
struct Woken(AtomicUsize);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// A reply past a limit sets its connection closing from the thread that
/// made it; the connection's task, waiting for its client, is woken to
/// end (ADR-039: by its waker, with no channel kept for it).
#[test]
fn closing_a_connection_wakes_the_task_watching_for_it_once() {
    let guards = Connections::default();
    let budget = ConnBudget::new(InFlight::default(), guards, Node::new(&guards));
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(Arc::clone(&woken));
    assert!(!budget.watch_close(&waker), "it is not closing yet");
    assert_eq!(woken.0.load(Ordering::SeqCst), 0);
    budget.close();
    assert!(budget.is_closing());
    assert_eq!(woken.0.load(Ordering::SeqCst), 1, "the task was not woken");
    budget.close();
    assert_eq!(woken.0.load(Ordering::SeqCst), 1, "woken by a second close");
    assert!(
        budget.watch_close(&waker),
        "a task that starts watching a closing connection is told at once"
    );
}

#[test]
fn a_connection_s_budget_stays_within_five_cache_lines() {
    let size = size_of::<ConnBudget>();
    assert!(size <= 320, "ConnBudget = {size}");
}
