//! What a claim over several shards answers once its rounds are over
//! (ADR-045 step 8): a refusal ran nothing, so the Flows other rounds took
//! stand; a round that may have run without naming what it claimed leaves
//! the claim's outcome unknown, however many the others took.

use std::time::{Duration, Instant};

use wf_application::commands::queue::{ClaimedFlow, ServiceError};

use super::round::{answer, soonest};
use crate::supervision::shard::state::Peeked;

fn claimed(id: &str, fence: u64) -> ClaimedFlow {
    ClaimedFlow {
        id: id.as_bytes().to_vec(),
        partition: b"p1".to_vec(),
        lease_token: format!("w1:1:{fence}").into_bytes(),
        fence,
        run_state: b"queued".to_vec(),
        priority: 0,
        reclaimed: false,
        record: None,
    }
}

#[test]
fn a_round_that_may_have_run_leaves_the_claim_unknown_after_others_took_flows() {
    let taken = vec![claimed("p1-c0-4", 1), claimed("p1-c2-9", 3)];
    let unavailable = answer(taken.clone(), true, Some(ServiceError::Unavailable), true);
    assert_eq!(unavailable, Err(ServiceError::Unavailable));
    // A refusal answered after it in the same round does not make it known.
    let rerouted = answer(taken, true, Some(ServiceError::Reroute), true);
    assert_eq!(rerouted, Err(ServiceError::Unavailable));
}

#[test]
fn a_round_refused_after_others_took_flows_answers_those_flows() {
    let taken = vec![claimed("p1-c0-4", 1)];
    let rerouted = answer(taken.clone(), true, Some(ServiceError::Reroute), false);
    assert_eq!(rerouted, Ok(taken.clone()));
    assert_eq!(answer(taken.clone(), true, None, false), Ok(taken));
}

#[test]
fn a_claim_that_took_nothing_answers_its_failure() {
    let rerouted = answer(
        Vec::<ClaimedFlow>::new(),
        false,
        Some(ServiceError::Reroute),
        false,
    );
    assert_eq!(rerouted, Err(ServiceError::Reroute));
    let unavailable = answer(
        Vec::<ClaimedFlow>::new(),
        false,
        Some(ServiceError::Unavailable),
        true,
    );
    assert_eq!(unavailable, Err(ServiceError::Unavailable));
}

#[test]
fn a_node_stopping_after_every_round_answered_answers_what_they_took() {
    // The router is gone once the rounds have answered: they named all
    // they took, so the claim's outcome is known.
    let taken = vec![claimed("p1-c0-4", 1)];
    let stopping = answer(taken.clone(), true, Some(ServiceError::Unavailable), false);
    assert_eq!(stopping, Ok(taken));
}

/// A claim that looks again asks only the shards that may have Flows now; what
/// another told of still falls due.
#[test]
fn a_later_look_keeps_the_time_an_earlier_one_told_of() {
    let peeked = |wait_ms| {
        let told = Peeked {
            wait_ms,
            ..Peeked::default()
        };
        [(0, 0, told)]
    };
    let now = Instant::now();
    let at = |ms| now.checked_add(Duration::from_millis(ms));
    let first = soonest(None, &peeked(Some(20)), now);
    assert_eq!(first, at(20));
    assert_eq!(soonest(first, &peeked(None), now), at(20));
    assert_eq!(soonest(first, &peeked(Some(30)), now), at(20));
    assert_eq!(soonest(first, &peeked(Some(5)), now), at(5));
}
