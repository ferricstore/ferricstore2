//! A claim that looked before the last Flows came. The Flow it was woken for may
//! have gone to the claim that one of those woke, which leaves that one to it.

use wf_application::commands::queue::{Cancellation, ClaimFlows, ClaimGovernance, Partition};

use super::super::model::{Parked, PartitionScope, Wake};
use super::woken::{Fixture, told};

/// Parks claim `id` after `change`, as one does that was woken for a Flow of
/// partition `a` and found nothing.
fn park_woken(fixture: &mut Fixture, id: usize, change: impl FnOnce(&mut Parked)) {
    let request = ClaimFlows {
        flow_type: b"jobs".to_vec(),
        states: vec![b"queued".to_vec()],
        worker: b"w".to_vec(),
        lease_ms: 1_000,
        limit: 1,
        priority: None,
        partitions: None,
        any_partition: true,
        prefer: None,
        reclaim: None,
        block_ms: Some(0),
        cancellation: None,
        now_ms: None,
        records: None,
        governance: ClaimGovernance::default(),
    };
    fixture.park(id, |entry| {
        let resume = std::mem::replace(&mut entry.resume, Box::new(|_| {}));
        let known = (None, None, Some(told("a")));
        *entry = Parked::for_claim(&request, None, entry.epoch, known, resume);
        change(entry);
    });
}

/// It looked before the last Flow came.
fn late(entry: &mut Parked) {
    entry.epoch = entry.epoch.wrapping_sub(1);
}

/// Its client went away.
fn gone(entry: &mut Parked) {
    let stop = Cancellation::new();
    stop.cancel();
    entry.cancellation = Some(stop);
}

#[test]
fn a_claim_that_looks_again_knows_what_it_was_woken_for() -> Result<(), String> {
    let mut fixture = Fixture::new();
    park_woken(&mut fixture, 0, late);
    assert_eq!(fixture.told()?, [(0, Wake::Arrived(told("a")))]);
    Ok(())
}

/// It does not look again, so the next one has to.
#[test]
fn a_claim_whose_client_is_gone_wakes_the_next_for_what_it_did_not_see() -> Result<(), String> {
    let mut fixture = Fixture::new();
    fixture.park(0, |_| {});
    fixture.park(1, |_| {});
    park_woken(&mut fixture, 2, |entry| {
        late(entry);
        gone(entry);
    });
    let woken = [(0, Wake::Arrived(told("a"))), (2, Wake::Cancelled)];
    assert_eq!(fixture.told()?, woken);
    // This one saw all there was.
    park_woken(&mut fixture, 3, gone);
    assert_eq!(fixture.told()?, [(3, Wake::Cancelled)]);
    Ok(())
}

/// What it passes on is one Flow, and when the one it waited for falls due is
/// another's.
#[test]
fn a_claim_whose_client_is_gone_also_hands_on_when_a_flow_falls_due() -> Result<(), String> {
    let mut fixture = Fixture::new();
    fixture.park(0, |entry| {
        entry.scope = PartitionScope::Listed([Partition::Auto(3)].into());
    });
    let due = fixture.at(5);
    park_woken(&mut fixture, 1, |entry| {
        entry.due = Some(due);
        late(entry);
        gone(entry);
    });
    assert_eq!(fixture.told()?, [(1, Wake::Cancelled)]);
    assert_eq!(fixture.fire(5)?, [(0, Wake::Retry)]);
    Ok(())
}

/// One that waits saw all there was, and is done with what it was woken for.
#[test]
fn a_claim_that_waits_is_woken_for_what_comes_next() -> Result<(), String> {
    let mut fixture = Fixture::new();
    park_woken(&mut fixture, 0, |entry| {
        entry.scope = PartitionScope::Listed([Partition::Auto(3)].into());
    });
    let (end, due) = (fixture.at(1), fixture.at(5));
    fixture.park(1, |entry| {
        (entry.deadline, entry.due) = (Some(end), Some(due));
        entry.woken = Some(told("__flow_auto__:9"));
    });
    assert_eq!(fixture.fire(1)?, [(1, Wake::Expired)]);
    assert_eq!(fixture.fire(5)?, [(0, Wake::Retry)]);
    Ok(())
}
