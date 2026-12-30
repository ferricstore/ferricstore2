//! An arrival wakes first the waiters that prefer its state (ADR-066).

use super::super::super::model::{ArrivalPartition, PartitionScope, Wake};
use super::super::{Arrival, arrival, take_log};
use super::Fixture;
use wf_application::commands::queue::Partition;

impl Fixture {
    /// Parks waiter `id`, which takes any state and prefers `partitions` and
    /// `states`.
    fn park_for(&mut self, id: usize, partitions: &[&str], states: &[&str]) {
        self.park_in(PartitionScope::Any, id, (partitions, states));
    }

    /// The same for one that takes from `scope` only.
    fn park_in(
        &mut self,
        scope: PartitionScope,
        id: usize,
        (partitions, states): (&[&str], &[&str]),
    ) {
        let mut entry = self.entry(id, scope, partitions);
        entry.states = Vec::new();
        if let Some(prefer) = entry.prefer.as_mut() {
            prefer.states = states.iter().map(|name| name.as_bytes().to_vec()).collect();
        }
        self.board.park(entry, self.now);
    }

    /// The waiters `count` Flows in `state` of partition `name` wake, in order.
    fn woken_in(&mut self, name: &str, state: &str, count: usize) -> Result<Vec<usize>, String> {
        let partition = ArrivalPartition::from_bytes(name.as_bytes());
        let flows = Arrival {
            state: state.as_bytes().to_vec(),
            ..arrival(b"jobs", partition, count)
        };
        self.board.arrived(&[flows], self.now);
        let log = take_log(&self.log)?;
        let id = |(id, wake)| (wake == Wake::Retry).then_some(id);
        let ids: Option<Vec<usize>> = log.into_iter().map(id).collect();
        ids.ok_or_else(|| "a waiter was woken for another reason".to_owned())
    }
}

#[test]
fn best_state_first_then_longest_parked_then_the_others() -> Result<(), String> {
    for partition in ["a", "__flow_auto__:3"] {
        let mut fixture = Fixture::new();
        fixture.park_for(0, &[], &[]);
        fixture.park_for(1, &[], &["letter", "render"]);
        fixture.park_for(2, &[], &["render"]);
        fixture.park_for(3, &[], &["plan"]);
        fixture.park_for(4, &[], &["render", "letter"]);
        assert_eq!(fixture.woken_in(partition, "render", 2)?, [2, 4]);
        assert_eq!(fixture.woken_in(partition, "render", 2)?, [1, 0]);
        assert_eq!(fixture.woken_in(partition, "letter", 5)?, [3]);
        assert!(fixture.board.none_prefers(), "one that left is still kept");
    }
    Ok(())
}

fn only(name: &str) -> PartitionScope {
    PartitionScope::Listed([Partition::parse(name.as_bytes())].into())
}

/// Each tenant's worker waits for its own partition and prefers the same
/// state: an arrival for one of them does not look at the others'.
#[test]
fn a_worker_of_another_partition_is_not_looked_at() -> Result<(), String> {
    let mut fixture = Fixture::new();
    for id in 0..50 {
        fixture.park_in(only(&format!("tenant-{id}")), id, (&[], &["render"]));
    }
    fixture.park_in(PartitionScope::Auto, 50, (&[], &["render"]));
    fixture.park_in(PartitionScope::Any, 51, (&[], &["letter", "render"]));
    let looked_at = |fixture: &Fixture, name: Option<&str>| {
        let name = name.map(str::as_bytes);
        fixture.board.preferring(b"jobs", name, b"render")
    };
    assert_eq!(looked_at(&fixture, Some("tenant-3")), [3, 51]);
    assert_eq!(looked_at(&fixture, Some("another")), [51]);
    assert_eq!(looked_at(&fixture, None), [50, 51]);
    assert_eq!(fixture.woken_in("tenant-3", "render", 2)?, [3, 51]);
    assert_eq!(fixture.woken_in("__flow_auto__:9", "render", 2)?, [50]);
    for id in (0..50).filter(|id| *id != 3) {
        let tenant = format!("tenant-{id}");
        assert_eq!(fixture.woken_in(&tenant, "render", 1)?, [id]);
    }
    assert!(fixture.board.none_prefers(), "one that left is still kept");
    Ok(())
}

/// Those that take from the one partition and those that take from any are
/// woken in one order.
#[test]
fn a_narrow_and_a_wide_scope_share_one_order() -> Result<(), String> {
    let mut fixture = Fixture::new();
    fixture.park_in(PartitionScope::Any, 0, (&[], &["letter", "render"]));
    fixture.park_in(only("a"), 1, (&[], &["letter", "render"]));
    fixture.park_in(only("a"), 2, (&[], &["render"]));
    fixture.park_in(PartitionScope::Any, 3, (&[], &["render"]));
    fixture.park_in(only("a"), 4, (&["a"], &["render"]));
    assert_eq!(fixture.woken_in("a", "render", 5)?, [4, 2, 3, 0, 1]);
    Ok(())
}

#[test]
fn the_partition_decides_before_the_state() -> Result<(), String> {
    let mut fixture = Fixture::new();
    fixture.park_for(0, &[], &["render"]);
    fixture.park_for(1, &["b", "a"], &["render"]);
    fixture.park_for(2, &["a"], &["letter"]);
    fixture.park_for(3, &["a"], &[]);
    fixture.park_for(4, &["a"], &["letter", "render"]);
    fixture.park_for(5, &["a"], &["render"]);
    fixture.park_for(6, &["c"], &["render", "letter"]);
    fixture.park_for(7, &[], &["letter", "render"]);
    // Partition `a` first: by its place in the list, then by the state's, then
    // by how long each waited. Then the state alone.
    assert_eq!(
        fixture.woken_in("a", "render", 8)?,
        [5, 4, 2, 3, 1, 0, 6, 7]
    );
    assert!(fixture.board.none_prefers(), "one that left is still kept");
    Ok(())
}

#[test]
fn a_waiter_that_prefers_both_is_woken_once() -> Result<(), String> {
    let mut fixture = Fixture::new();
    fixture.park_for(0, &["a", "b"], &["render", "letter"]);
    fixture.park_for(1, &["a", "b"], &["render", "letter"]);
    fixture.park_for(2, &[], &[]);
    assert_eq!(fixture.woken_in("a", "render", 2)?, [0, 1]);
    assert_eq!(fixture.woken_in("a", "render", 1)?, [2]);
    Ok(())
}

#[test]
fn a_waiter_that_does_not_take_the_state_is_passed_over() -> Result<(), String> {
    let mut fixture = Fixture::new();
    // The parser refuses such a preference.
    let mut other = fixture.entry(0, PartitionScope::Any, &["a"]);
    other.states = vec![b"letter".to_vec()];
    if let Some(prefer) = other.prefer.as_mut() {
        prefer.states = vec![b"render".to_vec()];
    }
    fixture.board.park(other, fixture.now);
    fixture.park_for(1, &[], &["render"]);
    assert_eq!(fixture.woken_in("a", "render", 5)?, [1]);
    assert_eq!(fixture.woken_in("a", "letter", 1)?, [0]);
    Ok(())
}
