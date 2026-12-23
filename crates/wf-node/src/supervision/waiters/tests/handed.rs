//! A waiter that leaves hands on when the Flow it was woken for falls due, to
//! one that can take it and would not look by then.

use std::sync::Arc;

use wf_application::commands::queue::Partition;

use super::super::model::{PartitionScope, Wake};
use super::woken::{Fixture, told};

fn listed(name: &str) -> PartitionScope {
    PartitionScope::Listed(Arc::from([Partition::Named(name.as_bytes().to_vec())]))
}

/// Parks waiter `id` until `end` at most, which knows of a Flow of `name` that
/// falls due at `due`.
fn park_knowing(fixture: &mut Fixture, id: usize, (end, due): (u64, u64), name: &str) {
    let (end, due) = (fixture.at(end), fixture.at(due));
    fixture.park(id, |entry| {
        (entry.deadline, entry.due) = (Some(end), Some(due));
        entry.woken = Some(told(name));
    });
}

/// The one that looks sooner may take another Flow then, and be gone.
#[test]
fn a_time_goes_past_a_waiter_that_looks_sooner() -> Result<(), String> {
    let mut fixture = Fixture::new();
    park_knowing(&mut fixture, 0, (1, 5), "a");
    park_knowing(&mut fixture, 1, (9, 3), "b");
    fixture.park(2, |_| {});
    assert_eq!(fixture.fire(1)?, [(0, Wake::Expired)]);
    assert_eq!(fixture.fire(3)?, [(1, Wake::Arrived(told("b")))]);
    assert_eq!(fixture.fire(5)?, [(2, Wake::Arrived(told("a")))]);
    Ok(())
}

/// A waiter keeps one time, the sooner; the other goes to the next.
#[test]
fn a_time_that_makes_room_for_a_sooner_one_goes_on() -> Result<(), String> {
    let mut fixture = Fixture::new();
    park_knowing(&mut fixture, 0, (1, 3), "a");
    park_knowing(&mut fixture, 1, (9, 5), "b");
    fixture.park(2, |_| {});
    assert_eq!(fixture.fire(1)?, [(0, Wake::Expired)]);
    assert_eq!(fixture.fire(3)?, [(1, Wake::Arrived(told("a")))]);
    assert_eq!(fixture.fire(5)?, [(2, Wake::Arrived(told("b")))]);
    Ok(())
}

#[test]
fn a_time_goes_to_a_waiter_for_its_partition() -> Result<(), String> {
    let mut fixture = Fixture::new();
    park_knowing(&mut fixture, 0, (1, 5), "b");
    fixture.park(1, |entry| {
        let both = ["a", "c"].map(|name| Partition::Named(name.as_bytes().to_vec()));
        entry.scope = PartitionScope::Listed(Arc::from(both));
    });
    fixture.park(2, |entry| entry.scope = listed("a"));
    fixture.park(3, |entry| entry.scope = listed("b"));
    assert_eq!(fixture.fire(1)?, [(0, Wake::Expired)]);
    assert_eq!(fixture.fire(5)?, [(3, Wake::Arrived(told("b")))]);
    Ok(())
}

/// It may take the arrived one and be gone.
#[test]
fn a_waiter_woken_for_another_flow_as_its_own_falls_due_hands_that_on() -> Result<(), String> {
    let mut fixture = Fixture::new();
    park_knowing(&mut fixture, 0, (9, 5), "a");
    fixture.park(1, |_| {});
    let now = fixture.at(5);
    assert_eq!(
        fixture.arrive_at("b", now)?,
        [(0, Wake::Arrived(told("b")))]
    );
    assert_eq!(fixture.fire(5)?, [(1, Wake::Arrived(told("a")))]);
    Ok(())
}
