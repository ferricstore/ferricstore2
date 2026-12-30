use std::sync::Arc;

use wf_application::commands::queue::{ClaimFlows, ClaimGovernance, Partition, Preference};

use super::super::Peeked;
use super::{shares, start_windows};
use crate::supervision::shard::state::Ranking;

mod waiting;

const REST: u8 = u8::MAX;

fn request(limit: usize, window_ms: u64) -> Arc<ClaimFlows> {
    Arc::new(ClaimFlows {
        flow_type: b"jobs".to_vec(),
        states: Vec::new(),
        worker: b"w".to_vec(),
        lease_ms: 1_000,
        limit,
        priority: None,
        partitions: None,
        any_partition: true,
        prefer: Some(Box::new(Preference {
            partitions: vec![Partition::parse(b"a"), Partition::parse(b"b")],
            states: Vec::new(),
            window_ms,
            from_ms: None,
        })),
        reclaim: Some(0),
        block_ms: None,
        cancellation: None,
        now_ms: None,
        records: None,
        governance: ClaimGovernance::default(),
    })
}

/// Shard `index` that answers with `flows` of `priority`.
fn part(
    index: usize,
    (expired, priority): (bool, u8),
    flows: &[(u64, u8)],
) -> (usize, usize, Peeked) {
    let ranking = Ranking {
        expired,
        priority,
        flows: flows.to_vec(),
    };
    let peeked = Peeked {
        available: flows.len(),
        ranking: Some(Box::new(ranking)),
        ..Peeked::default()
    };
    (index, 0, peeked)
}

fn from(request: &ClaimFlows) -> Option<u64> {
    request.prefer.as_ref().and_then(|prefer| prefer.from_ms)
}

#[test]
fn each_shard_is_asked_for_its_flows_among_the_first() {
    let parts = [
        part(0, (false, 0), &[(100, REST), (150, REST)]),
        part(1, (false, 0), &[(500, 1), (700, 1)]),
        part(3, (false, 0), &[(300, REST), (900, 0), (1_100, 0)]),
    ];
    // One window over all: a, a, b, then the oldest of the rest.
    let mut one = request(4, 60_000);
    assert_eq!(shares(&mut one, 4, &parts), Some(vec![(3, 2), (1, 2)]));
    assert_eq!(from(&one), Some(100));
    let mut most = request(6, 60_000);
    assert_eq!(
        shares(&mut most, 6, &parts),
        Some(vec![(3, 2), (1, 2), (0, 2)])
    );
    // Windows of 450 ms from 100: [100, 550) then [550, 1000).
    let mut narrow = request(5, 450);
    assert_eq!(
        shares(&mut narrow, 5, &parts),
        Some(vec![(1, 1), (0, 2), (3, 2)])
    );
}

#[test]
fn due_flows_come_before_expired_ones_and_higher_priorities_first() {
    let parts = [
        part(0, (true, 2), &[(10, 0)]),
        part(1, (false, 0), &[(20, 0), (30, 0)]),
        part(2, (false, 1), &[(40, REST)]),
    ];
    let mut all = request(4, 60_000);
    assert_eq!(shares(&mut all, 4, &parts), Some(vec![(2, 1)]));
    assert_eq!(from(&all), Some(40));
    let (first, _) = parts.split_at(2);
    assert_eq!(shares(&mut all, 3, first), Some(vec![(1, 2)]));
    let (expired, _) = parts.split_at(1);
    assert_eq!(shares(&mut all, 3, expired), Some(vec![(0, 1)]));
    assert_eq!(from(&all), Some(10));
}

#[test]
fn a_claim_without_a_preference_is_split_as_before() {
    let mut plain = request(4, 60_000);
    Arc::make_mut(&mut plain).prefer = None;
    let before = Arc::clone(&plain);
    let parts = [part(0, (false, 0), &[(10, REST)])];
    assert_eq!(shares(&mut plain, 4, &parts), None);
    start_windows(&mut plain, Some(5));
    assert!(Arc::ptr_eq(&before, &plain), "nothing was copied");
    // Nothing to give is not a split either.
    let nothing = [(0, 0, Peeked::default())];
    assert_eq!(shares(&mut request(4, 60_000), 4, &nothing), None);
}
