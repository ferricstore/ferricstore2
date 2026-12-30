//! A claim that prefers states (ADR-066).

use wf_application::commands::queue::{ClaimFlows, Preference};

use super::{NEXT, Ordering, TestResult, any_one, create, ids, prefer, request, shard};

/// A claim of `limit` Flows that prefers `partitions` and `states`.
pub(super) fn preferring(
    limit: usize,
    partitions: &[&str],
    states: &[&str],
    window_ms: u64,
) -> ClaimFlows {
    let prefer = Preference {
        states: states.iter().map(|name| name.as_bytes().to_vec()).collect(),
        ..prefer(partitions, window_ms)
    };
    request(limit, prefer)
}

#[test]
fn takes_the_states_it_prefers_first_and_then_the_rest() -> TestResult {
    let mut shard = shard()?;
    for (id, state, due) in [
        ("plan-1", "plan", 10),
        ("letter-1", "letter", 20),
        ("render-1", "render", 30),
        ("letter-2", "letter", 40),
        ("render-2", "render", 50),
        ("later", "render", 5_000),
    ] {
        create(&mut shard, (id, id), (state, 0, due))?;
    }
    let all = preferring(10, &[], &["render", "letter"], 60_000);
    assert_eq!(
        ids(&mut shard, 100, &all),
        ["render-1", "render-2", "letter-1", "letter-2", "plan-1"]
    );
    Ok(())
}

#[test]
fn the_partition_decides_before_the_state() -> TestResult {
    let mut shard = shard()?;
    for (id, partition, state, due) in [
        ("b-plan", "b", "plan", 10),
        ("b-render", "b", "render", 20),
        ("a-plan", "a", "plan", 30),
        ("a-render", "a", "render", 40),
        ("c-render", "c", "render", 50),
    ] {
        create(&mut shard, (id, partition), (state, 0, due))?;
    }
    let all = preferring(10, &["a", "b"], &["render"], 60_000);
    assert_eq!(
        ids(&mut shard, 100, &all),
        ["a-render", "a-plan", "b-render", "b-plan", "c-render"]
    );
    Ok(())
}

#[test]
fn a_flow_is_not_passed_over_for_one_due_a_window_later() -> TestResult {
    let mut shard = shard()?;
    create(&mut shard, ("other", "p"), ("plan", 0, 1_000))?;
    for number in 0..20 {
        let id = format!("mine-{number}");
        let due = 1_100 + number * 100;
        create(&mut shard, (&id, "p"), ("render", 0, due))?;
    }
    let one = preferring(1, &[], &["render"], 500);
    let mut order = Vec::new();
    for _ in 0..21 {
        order.extend(ids(&mut shard, 10_000, &one));
    }
    assert_eq!(order.iter().position(|id| id == "other"), Some(4));
    Ok(())
}

#[test]
fn priority_comes_before_the_state() -> TestResult {
    let mut shard = shard()?;
    create(&mut shard, ("mine", "p"), ("render", 0, 10))?;
    create(&mut shard, ("urgent", "p"), ("plan", 2, 90))?;
    let all = preferring(10, &[], &["render"], 60_000);
    assert_eq!(ids(&mut shard, 100, &all), ["urgent", "mine"]);
    Ok(())
}

#[test]
fn expired_leases_go_by_partition_and_not_by_state() -> TestResult {
    let mut shard = shard()?;
    for (id, partition, state) in [
        ("b-plan", "b", "plan"),
        ("b-render", "b", "render"),
        ("a-plan", "a", "plan"),
    ] {
        create(&mut shard, (id, partition), (state, 0, 10))?;
        let next = NEXT.fetch_add(1, Ordering::SeqCst);
        assert_eq!(ids(&mut shard, 100 + next, &any_one()), [id]);
    }
    let mut lost = preferring(10, &["a"], &["render"], 60_000);
    lost.reclaim = Some(0);
    assert_eq!(
        ids(&mut shard, 1_000_000, &lost),
        ["a-plan", "b-plan", "b-render"]
    );
    Ok(())
}
