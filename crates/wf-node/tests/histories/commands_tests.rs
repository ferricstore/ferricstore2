//! How the run reads the node's answers to its Flow commands (ADR-045),
//! from answers a node gave.

use serde_json::Value;

use crate::commands::{claimed, leases, partition, seen};
use crate::history::{Lease, Phase, Seen};

/// A `FLOW.GET` answer's value, as a node gave it.
const QUEUED: &str = r#"{"id":"p1-c0-1","priority":0,"type":"h","version":1,"state":"queued","payload_ref":null,"parent_flow_id":null,"root_flow_id":"p1-c0-1","correlation_id":null,"partition_key":"p1","retention_ttl_ms":604800000,"history_hot_max_events":0,"history_max_events":100000,"ttl_ms":null,"fencing_token":0,"lease_token":null,"created_at_ms":1797769327306,"updated_at_ms":1797769327306,"next_run_at_ms":1797769327306,"lease_deadline_ms":0,"attempts":0,"run_state":null,"lease_owner":null,"terminal_retention_until_ms":null,"child_groups":{},"parent_partition_key":null,"error_ref":null,"result_ref":null}"#;

/// A `FLOW.CLAIM_DUE` answer's value, as a node gave it.
const CLAIMED: &str = r#"[{"id":"p1-c0-1","priority":0,"type":"h","version":2,"state":"running","payload_ref":null,"parent_flow_id":null,"root_flow_id":"p1-c0-1","correlation_id":null,"partition_key":"p1","retention_ttl_ms":604800000,"history_hot_max_events":0,"history_max_events":100000,"ttl_ms":null,"fencing_token":1,"lease_token":"w1:1797769327327:1","created_at_ms":1797769327306,"updated_at_ms":1797769327327,"next_run_at_ms":1797769329327,"lease_deadline_ms":1797769329327,"attempts":0,"run_state":"queued","lease_owner":"w1","terminal_retention_until_ms":null,"child_groups":{},"parent_partition_key":null,"error_ref":null,"result_ref":null}]"#;

fn value(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or(Value::Bool(false))
}

/// `QUEUED` with `state`, `fencing_token` and `version` replaced.
fn record(state: &str, fence: u64, version: u64) -> Value {
    let mut record = value(QUEUED);
    if let Some(fields) = record.as_object_mut() {
        fields.insert("state".to_owned(), Value::from(state));
        fields.insert("fencing_token".to_owned(), Value::from(fence));
        fields.insert("version".to_owned(), Value::from(version));
    }
    record
}

#[test]
fn a_read_shows_a_flow_s_phase_fence_and_version() {
    let present = |phase, fence, version| {
        Some(Seen::Present {
            phase,
            fence,
            version,
        })
    };
    assert_eq!(seen(&value(QUEUED)), present(Phase::Waiting, 0, 1));
    assert_eq!(
        seen(&record("running", 3, 7)),
        present(Phase::Running, 3, 7)
    );
    assert_eq!(
        seen(&record("completed", 1, 4)),
        present(Phase::Completed, 1, 4)
    );
    assert_eq!(seen(&record("failed", 2, 5)), present(Phase::Failed, 2, 5));
    assert_eq!(
        seen(&record("cancelled", 0, 2)),
        present(Phase::Cancelled, 0, 2)
    );
    // Queued again after a retry, or moved to `again`, a Flow waits.
    assert_eq!(seen(&record("queued", 2, 4)), present(Phase::Waiting, 2, 4));
    assert_eq!(seen(&record("again", 1, 3)), present(Phase::Waiting, 1, 3));
    assert_eq!(seen(&Value::Null), Some(Seen::Absent));
    assert_eq!(
        seen(&record("paused", 1, 4)),
        None,
        "a state the model lacks"
    );
    assert_eq!(seen(&Value::from("OK")), None);
}

#[test]
fn a_claim_answers_each_flow_s_lease() {
    assert_eq!(
        leases(&value(CLAIMED)),
        Some(vec![Lease {
            flow: "p1-c0-1".to_owned(),
            fence: 1,
            token: "w1:1797769327327:1".to_owned(),
        }])
    );
    assert_eq!(leases(&value("[]")), Some(Vec::new()));
    assert_eq!(
        leases(&value(&format!("[{QUEUED}]"))),
        None,
        "no lease token"
    );
    assert_eq!(leases(&Value::Null), None);
}

fn names(partitions: &[&str]) -> Vec<String> {
    partitions.iter().map(|name| (*name).to_owned()).collect()
}

#[test]
fn a_claim_s_answer_with_a_flow_of_another_partition_is_not_read() {
    let answer = value(CLAIMED);
    assert_eq!(claimed(&answer, &names(&["p1"])), leases(&answer));
    assert_eq!(claimed(&answer, &names(&["p2"])), None, "p1-c0-1 is in p1");
    assert_eq!(claimed(&value("[]"), &names(&["p2"])), Some(Vec::new()));
}

#[test]
fn a_claim_of_two_partitions_reads_flows_of_either() {
    let answer = value(CLAIMED);
    assert_eq!(claimed(&answer, &names(&["p0", "p1"])), leases(&answer));
    assert_eq!(claimed(&answer, &names(&["p1", "p0"])), leases(&answer));
    assert_eq!(
        claimed(&answer, &names(&["p0", "p2"])),
        None,
        "p1-c0-1 is in p1"
    );
}

#[test]
fn a_flow_s_id_begins_with_its_partition() {
    assert_eq!(partition("p2-c1-7"), "p2");
    assert_eq!(partition("p0-c3-12"), "p0");
}
