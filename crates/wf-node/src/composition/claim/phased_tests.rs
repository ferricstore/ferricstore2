//! What a claim in passes answers when a pass fails (ADR-045 step 6): a
//! refusal ran nothing, so the Flows the passes before it took stand; a
//! pass that may have run without naming what it claimed leaves the
//! claim's outcome unknown.

use wf_application::commands::queue::{ClaimedFlow, ServiceError};

use super::phased::failed_pass;

fn claimed(id: &str, fence: u64) -> ClaimedFlow {
    ClaimedFlow {
        id: id.as_bytes().to_vec(),
        partition: b"p2".to_vec(),
        lease_token: format!("w1:1:{fence}").into_bytes(),
        fence,
        run_state: b"queued".to_vec(),
        priority: 0,
        reclaimed: false,
        record: None,
    }
}

#[test]
fn a_pass_refused_after_earlier_passes_took_flows_answers_those_flows() {
    let taken = vec![claimed("p2-c2-22", 6), claimed("p2-c1-102", 1)];
    let rerouted = failed_pass(taken.clone(), ServiceError::Reroute);
    assert_eq!(rerouted, Ok(taken.clone()));
    assert_eq!(failed_pass(taken.clone(), ServiceError::Busy), Ok(taken));
}

#[test]
fn a_pass_refused_before_any_flow_was_taken_answers_the_refusal() {
    let rerouted = failed_pass(Vec::new(), ServiceError::Reroute);
    assert_eq!(rerouted, Err(ServiceError::Reroute));
}

#[test]
fn a_pass_that_may_have_run_leaves_the_claim_unknown_after_flows_were_taken() {
    let taken = vec![claimed("p2-c2-22", 6)];
    let unavailable = failed_pass(taken, ServiceError::Unavailable);
    assert_eq!(unavailable, Err(ServiceError::Unavailable));
}
