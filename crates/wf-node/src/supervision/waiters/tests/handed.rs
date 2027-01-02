//! A waiter that leaves hands on when the Flow it was woken for falls due, to
//! one that can take it and would not look by then.

use std::sync::Arc;

use wf_application::commands::queue::{Cancellation, Partition};

use super::super::Woken;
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

fn autos(buckets: &[u8]) -> PartitionScope {
    PartitionScope::Listed(buckets.iter().copied().map(Partition::Auto).collect())
}

/// It is not told which automatic partition the Flow is in, and may not take it.
#[test]
fn a_time_goes_past_a_waiter_that_only_might_take_the_flow() -> Result<(), String> {
    let mut fixture = Fixture::new();
    fixture.park(0, |entry| entry.scope = autos(&[3]));
    park_knowing(&mut fixture, 1, (1, 5), "__flow_auto__:9");
    fixture.park(2, |_| {});
    assert_eq!(fixture.fire(1)?, [(1, Wake::Expired)]);
    assert_eq!(
        fixture.fire(5)?,
        [
            (0, Wake::Retry),
            (2, Wake::Arrived(told("__flow_auto__:9")))
        ]
    );
    Ok(())
}

/// Nobody is sure to take it, so each looks. One that knows of another Flow
/// keeps what it was told of that.
#[test]
fn all_that_might_take_a_flow_are_told_when_it_falls_due() -> Result<(), String> {
    let mut fixture = Fixture::new();
    fixture.park(0, |entry| entry.scope = autos(&[3]));
    park_knowing(&mut fixture, 1, (1, 5), "__flow_auto__:9");
    let later = fixture.at(8);
    fixture.park(2, |entry| {
        entry.scope = autos(&[4, 9]);
        (entry.due, entry.woken) = (Some(later), Some(told("b")));
    });
    fixture.park(3, |entry| entry.scope = listed("a"));
    assert_eq!(fixture.fire(1)?, [(1, Wake::Expired)]);
    assert_eq!(
        fixture.fire(5)?,
        [(0, Wake::Retry), (2, Wake::Arrived(told("b")))]
    );
    assert_eq!(fixture.fire(9)?, []);
    Ok(())
}

/// However many look sooner: each may take another Flow then, and be gone.
#[test]
fn a_time_reaches_the_one_waiter_that_would_not_look() -> Result<(), String> {
    let mut fixture = Fixture::new();
    park_knowing(&mut fixture, 0, (1, 5), "a");
    let soon = fixture.at(4);
    for id in 1..=1_000 {
        fixture.park(id, |entry| entry.due = Some(soon));
    }
    fixture.park(1_001, |_| {});
    assert_eq!(fixture.fire(1)?, [(0, Wake::Expired)]);
    assert_eq!(fixture.fire(4)?.len(), 1_000);
    assert_eq!(fixture.fire(5)?, [(1_001, Wake::Arrived(told("a")))]);
    Ok(())
}

/// A claim looks before it parks, so one that parked since the Flow came knows
/// of it, or it cannot take it.
#[test]
fn a_waiter_that_parked_since_the_flow_came_is_not_told_of_it() -> Result<(), String> {
    for (before, told_of) in [(1, 0), (2, 1)] {
        let mut fixture = Fixture::new();
        let (end, due) = (fixture.at(1), fixture.at(5));
        fixture.park(0, |entry| {
            (entry.deadline, entry.due) = (Some(end), Some(due));
            entry.woken = Some(Woken {
                before,
                ..told("a")
            });
        });
        fixture.park(1, |_| {});
        assert_eq!(fixture.fire(1)?, [(0, Wake::Expired)]);
        assert_eq!(fixture.fire(5)?.len(), told_of, "{before}");
    }
    Ok(())
}

/// What falls due may be another Flow than the one it was woken for, and have
/// come later. One that parked between the two does not know of it.
#[test]
fn a_waiter_that_parked_before_who_knows_of_a_flow_is_told() -> Result<(), String> {
    let mut fixture = Fixture::new();
    fixture.park(0, |_| {});
    assert_eq!(fixture.arrive_at("a", fixture.at(0))?.len(), 1);
    fixture.park(1, |_| {});
    let (end, due) = (fixture.at(1), fixture.at(5));
    fixture.park(0, |entry| {
        (entry.deadline, entry.due) = (Some(end), Some(due));
        // As it was woken: one had parked then.
        entry.woken = Some(Woken {
            before: 1,
            ..told("a")
        });
    });
    assert_eq!(fixture.fire(1)?, [(0, Wake::Expired)]);
    assert_eq!(fixture.fire(5)?, [(1, Wake::Arrived(told("a")))]);
    Ok(())
}

/// Many that leave at once do not keep the thread from its other work: some are
/// told of now, the rest after it.
#[test]
fn the_times_of_many_that_leave_are_handed_on_in_parts() -> Result<(), String> {
    let mut fixture = Fixture::new();
    for id in 0..200 {
        park_knowing(&mut fixture, id, (1, 5 + id as u64), "a");
    }
    for id in 200..1_200 {
        fixture.park(id, |entry| entry.states = vec![b"review".to_vec()]);
    }
    for id in 1_200..1_400 {
        fixture.park(id, |_| {});
    }
    assert_eq!(fixture.fire(1)?.len(), 200);
    let mut parts = 1;
    while fixture.untold() > 0 {
        assert_eq!(fixture.fire(1)?, []);
        parts += 1;
    }
    assert!((5..50).contains(&parts), "{parts}");
    for id in 0..200 {
        let taker = [(1_200 + id, Wake::Arrived(told("a")))];
        assert_eq!(fixture.fire(5 + id as u64)?, taker);
    }
    Ok(())
}

/// Many workers leave at once, each with a Flow it knew of, beside far more that
/// wait for other work. To find who can take each would be a search through all
/// of these for each Flow, so those that stay look for themselves.
#[test]
fn when_many_leave_at_once_the_others_look_for_themselves() -> Result<(), String> {
    for (leave, all_look) in [(1_000, false), (3_000, true)] {
        let mut fixture = Fixture::new();
        for id in 0..leave {
            park_knowing(&mut fixture, id, (1, 5), "a");
        }
        for id in leave..leave + 20_000 {
            fixture.park(id, |entry| entry.states = vec![b"review".to_vec()]);
        }
        let last = leave + 20_000;
        fixture.park(last, |_| {});
        let woken = fixture.fire(1)?;
        assert_eq!(woken.len() > leave, all_look, "{leave}");
        assert!(fixture.untold() <= 1_024, "{}", fixture.untold());
        if all_look {
            // In the order they parked in.
            let order: Vec<_> = woken.iter().skip(leave).map(|(id, _)| *id).collect();
            assert!(order.is_sorted() && order.last() == Some(&last));
            continue;
        }
        for _ in 0..leave {
            assert_eq!(fixture.fire(2)?, []);
        }
        assert_eq!(fixture.untold(), 0);
        assert_eq!(fixture.fire(5)?, [(last, Wake::Arrived(told("a")))]);
    }
    Ok(())
}

/// One whose client is gone takes nothing for it, also when all look for
/// themselves before the board asked who is gone.
#[test]
fn when_all_look_for_themselves_those_whose_client_is_gone_do_not() -> Result<(), String> {
    let mut fixture = Fixture::new();
    for id in 0..3_000 {
        park_knowing(&mut fixture, id, (1, 5), "a");
    }
    for id in 3_000..23_000 {
        fixture.park(id, |entry| entry.states = vec![b"review".to_vec()]);
    }
    let gone = Cancellation::new();
    fixture.park(23_000, |entry| entry.cancellation = Some(gone.clone()));
    fixture.park(23_001, |_| {});
    gone.cancel();
    let woken = fixture.fire(1)?;
    let last: Vec<_> = woken
        .iter()
        .rev()
        .take(2)
        .map(|(id, wake)| (*id, wake))
        .collect();
    let expected = [(23_001, &Wake::Retry), (23_000, &Wake::Cancelled)];
    assert_eq!(last, expected);
    Ok(())
}
