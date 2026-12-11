use std::mem::offset_of;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use super::super::{Connections, InFlight};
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
        max_inbound.saturating_sub(budget.inbound_chunk)
    );
    assert_eq!(steady_outbound, budget.outbound_chunk);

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
        assert!(c1.local_inbound.load(Ordering::Acquire) > 0);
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
