use wf_application::commands::flow;

use crate::codec::Value;
use crate::request;

use super::super::typed_fast_spawn::fast_spawn_children;
use super::super::typed_fast_steps::fast_run_steps_many;
use super::{fast_signal, fast_start_and_claim};

fn encode_map(entries: Vec<(&str, Value)>) -> Result<Vec<u8>, String> {
    let map = Value::Map(
        entries
            .into_iter()
            .map(|(k, v)| (k.as_bytes().to_vec(), v))
            .collect(),
    );
    let mut out = Vec::new();
    map.encode(&mut out)
        .map_err(|_| "encode failed".to_owned())?;
    Ok(out)
}

#[test]
fn fast_signal_matches_generic_flow_parse() -> Result<(), String> {
    let passive = encode_map(vec![
        ("id", Value::Bin(b"f-sig".to_vec())),
        ("partition_key", Value::Bin(b"p1".to_vec())),
        ("signal", Value::Bin(b"ping".to_vec())),
    ])?;
    let fast = fast_signal(&passive, false).ok_or("expected fast passive signal")?;
    let args = request::options("FLOW.SIGNAL", &passive).map_err(|e| e.to_string())?;
    let generic = flow::parse("FLOW.SIGNAL", &args).map_err(|e| e.to_string())?;
    assert_eq!(fast, generic);

    let trans = encode_map(vec![
        ("id", Value::Bin(b"f-sig".to_vec())),
        ("signal", Value::Bin(b"go".to_vec())),
        (
            "if_state",
            Value::Arr(vec![
                Value::Bin(b"waiting".to_vec()),
                Value::Bin(b"paused".to_vec()),
            ]),
        ),
        ("transition_to", Value::Bin(b"ready".to_vec())),
        ("run_at_ms", Value::Int(5_000)),
    ])?;
    let fast = fast_signal(&trans, false).ok_or("expected fast transition signal")?;
    let args = request::options("FLOW.SIGNAL", &trans).map_err(|e| e.to_string())?;
    let generic = flow::parse("FLOW.SIGNAL", &args).map_err(|e| e.to_string())?;
    assert_eq!(fast, generic);

    // Signals with values or idempotency_key fall back cleanly.
    let with_key = encode_map(vec![
        ("id", Value::Bin(b"f-sig".to_vec())),
        ("signal", Value::Bin(b"ping".to_vec())),
        ("idempotency_key", Value::Bin(b"k1".to_vec())),
    ])?;
    assert!(fast_signal(&with_key, false).is_none());
    Ok(())
}

#[test]
fn fast_start_and_claim_matches_generic_flow_parse() -> Result<(), String> {
    let body = encode_map(vec![
        ("id", Value::Bin(b"f-sac".to_vec())),
        ("type", Value::Bin(b"orders".to_vec())),
        ("initial_state", Value::Bin(b"step1".to_vec())),
        ("worker", Value::Bin(b"w1".to_vec())),
        ("lease_ms", Value::Int(45_000)),
        ("payload", Value::Bin(vec![0xF7, b'F', b'T', 9])),
        ("priority", Value::Int(1)),
        ("now_ms", Value::Int(12_345)),
    ])?;
    for client_clock in [false, true] {
        let fast = fast_start_and_claim(&body, client_clock).ok_or("expected fast start")?;
        let mut args =
            request::options("FLOW.START_AND_CLAIM", &body).map_err(|e| e.to_string())?;
        if !client_clock {
            flow::strip_client_time(&mut args);
        }
        let generic = flow::parse("FLOW.START_AND_CLAIM", &args).map_err(|e| e.to_string())?;
        assert_eq!(fast, generic);
    }
    Ok(())
}

#[test]
fn fast_run_steps_many_matches_generic_flow_parse() -> Result<(), String> {
    let body = encode_map(vec![
        ("type", Value::Bin(b"chains".to_vec())),
        (
            "states",
            Value::Arr(vec![
                Value::Bin(b"s1".to_vec()),
                Value::Bin(b"s2".to_vec()),
                Value::Bin(b"s3".to_vec()),
            ]),
        ),
        ("worker", Value::Bin(b"w1".to_vec())),
        ("lease_ms", Value::Int(30_000)),
        ("payload", Value::Bin(b"in".to_vec())),
        ("result", Value::Bin(b"out".to_vec())),
        (
            "items",
            Value::Arr(vec![
                Value::Map(vec![(b"id".to_vec(), Value::Bin(b"c1".to_vec()))]),
                Value::Map(vec![
                    (b"id".to_vec(), Value::Bin(b"c2".to_vec())),
                    (b"partition_key".to_vec(), Value::Bin(b"p1".to_vec())),
                ]),
            ]),
        ),
    ])?;
    let fast = fast_run_steps_many(&body, false).ok_or("expected fast run_steps")?;
    let args = request::options("FLOW.RUN_STEPS_MANY", &body).map_err(|e| e.to_string())?;
    let generic = flow::parse("FLOW.RUN_STEPS_MANY", &args).map_err(|e| e.to_string())?;
    assert_eq!(fast, generic);
    Ok(())
}

#[test]
fn fast_spawn_children_matches_generic_flow_parse() -> Result<(), String> {
    let body = encode_map(vec![
        ("id", Value::Bin(b"parent-1".to_vec())),
        ("partition_key", Value::Bin(b"p1".to_vec())),
        ("lease_token", Value::Bin(b"w1:1:1".to_vec())),
        ("fencing_token", Value::Int(1)),
        ("group_id", Value::Bin(b"grp1".to_vec())),
        ("wait", Value::Bin(b"all".to_vec())),
        ("wait_state", Value::Bin(b"joining".to_vec())),
        (
            "exhaust_to",
            Value::Map(vec![
                (b"success".to_vec(), Value::Bin(b"joined".to_vec())),
                (b"failure".to_vec(), Value::Bin(b"failed_join".to_vec())),
            ]),
        ),
        ("type", Value::Bin(b"child_q".to_vec())),
        ("state", Value::Bin(b"queued".to_vec())),
        (
            "children",
            Value::Arr(vec![
                Value::Map(vec![
                    (b"id".to_vec(), Value::Bin(b"c1".to_vec())),
                    (b"payload".to_vec(), Value::Bin(b"one".to_vec())),
                ]),
                Value::Map(vec![
                    (b"id".to_vec(), Value::Bin(b"c2".to_vec())),
                    (b"payload".to_vec(), Value::Bin(b"two".to_vec())),
                    (b"priority".to_vec(), Value::Int(2)),
                ]),
            ]),
        ),
    ])?;
    let fast = fast_spawn_children(&body, false).ok_or("expected fast spawn_children")?;
    let args = request::options("FLOW.SPAWN_CHILDREN", &body).map_err(|e| e.to_string())?;
    let generic = flow::parse("FLOW.SPAWN_CHILDREN", &args).map_err(|e| e.to_string())?;
    assert_eq!(fast, generic);

    // Duplicate child id falls back cleanly to generic error.
    let dup = encode_map(vec![
        ("id", Value::Bin(b"parent-1".to_vec())),
        ("partition_key", Value::Bin(b"p1".to_vec())),
        ("fencing_token", Value::Int(1)),
        ("group_id", Value::Bin(b"grp1".to_vec())),
        ("success", Value::Bin(b"done".to_vec())),
        ("failure", Value::Bin(b"err".to_vec())),
        ("type", Value::Bin(b"child_q".to_vec())),
        (
            "children",
            Value::Arr(vec![
                Value::Map(vec![(b"id".to_vec(), Value::Bin(b"c1".to_vec()))]),
                Value::Map(vec![(b"id".to_vec(), Value::Bin(b"c1".to_vec()))]),
            ]),
        ),
    ])?;
    assert!(fast_spawn_children(&dup, false).is_none());
    Ok(())
}

/// Only a claim puts a Flow in `running`: the general form refuses a spawn
/// that would, so the fast one must leave it to it.
#[test]
fn fast_spawn_children_leaves_the_running_state_to_the_general_form() -> Result<(), String> {
    let state = |name: &str| Value::Bin(name.as_bytes().to_vec());
    let body = |success: &str, failure: &str, wait_state: &str, exhaust_to: bool| {
        let mut entries = vec![
            ("id", state("parent-1")),
            ("partition_key", state("p1")),
            ("fencing_token", Value::Int(1)),
            ("group_id", state("grp1")),
            ("wait", state("none")),
            ("wait_state", state(wait_state)),
            ("type", state("child_q")),
            (
                "children",
                Value::Arr(vec![Value::Map(vec![(b"id".to_vec(), state("c1"))])]),
            ),
        ];
        if exhaust_to {
            entries.push((
                "exhaust_to",
                Value::Map(vec![
                    (b"success".to_vec(), state(success)),
                    (b"failure".to_vec(), state(failure)),
                ]),
            ));
        } else {
            entries.push(("success", state(success)));
            entries.push(("failure", state(failure)));
        }
        encode_map(entries)
    };
    for exhaust_to in [true, false] {
        let good = body("joined", "broken", "joining", exhaust_to)?;
        assert!(fast_spawn_children(&good, false).is_some());
        for (success, failure, wait_state) in [
            ("running", "broken", "joining"),
            ("joined", "running", "joining"),
            ("joined", "broken", "running"),
        ] {
            let bad = body(success, failure, wait_state, exhaust_to)?;
            let args = request::options("FLOW.SPAWN_CHILDREN", &bad).map_err(|e| e.to_string())?;
            assert!(flow::parse("FLOW.SPAWN_CHILDREN", &args).is_err());
            assert!(
                fast_spawn_children(&bad, false).is_none(),
                "{success}/{failure}/{wait_state} taken by the fast form"
            );
        }
    }
    Ok(())
}
