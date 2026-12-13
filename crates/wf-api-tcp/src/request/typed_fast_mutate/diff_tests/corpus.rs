//! Fixture vocabulary and base requests for [`super`] differential fuzzing.

use crate::codec::Value;

/// Every typed-map fast decoder; each must agree with its generic parser.
pub(super) const NAMES: &[&str] = &[
    "FLOW.COMPLETE",
    "FLOW.TRANSITION",
    "FLOW.RETRY",
    "FLOW.FAIL",
    "FLOW.CANCEL",
    "FLOW.VALUE.PUT",
    "FLOW.CLAIM_DUE",
    "FLOW.RECLAIM",
    "FLOW.GET",
    "FLOW.HISTORY",
    "FLOW.CREATE",
    "FLOW.SIGNAL",
    "FLOW.EXTEND_LEASE",
    "FLOW.STEP_CONTINUE",
    "FLOW.START_AND_CLAIM",
    "FLOW.RUN_STEPS_MANY",
    "FLOW.SPAWN_CHILDREN",
    "FLOW.QUERY",
];

pub(super) const BINS: &[&str] = &[
    "",
    "a",
    "id1",
    "p1",
    "running",
    "completed",
    "failed",
    "cancelled",
    "queued",
    "s2",
    "any",
    "ANY",
    "all",
    "none",
    "jobs",
    "JOBS",
    "records",
    "record",
    "full",
    "ok_on_success",
    "jobs_compact",
    "jobs_compact_state",
    "jobs_compact_attrs",
    "fail_parent",
    "ignore",
    "cancel_children",
    "abandon_children",
    "FQL1",
    "FROM runs WHERE partition_key = @p RETURN COUNT",
    "__ferricstore_schedule",
    "__ferricstore_schedule__:x",
    "__flow_auto__:3",
    "__bad_group",
    "tok",
    "w1",
    "0-0",
    "1000-1",
    "01-1",
    "1-02",
    "1-",
    "-1",
];

pub(super) const INTS: &[i64] = &[
    0,
    -1,
    1,
    2,
    3,
    100,
    101,
    255,
    256,
    1_000,
    1_001,
    10_000,
    10_001,
    30_000,
    4_294_967_296,
    9_007_199_254_740_991,
    9_007_199_254_740_992,
    i64::MAX,
];

pub(super) const UNSIGNED: &[u64] = &[
    0,
    1,
    2,
    100,
    10_001,
    9_007_199_254_740_991,
    9_007_199_254_740_992,
    i64::MAX as u64,
    (i64::MAX as u64) + 1,
    u64::MAX,
];

pub(super) const KEYS: &[&str] = &[
    "id",
    "partition_key",
    "lease_token",
    "fencing_token",
    "now_ms",
    "from_state",
    "to_state",
    "run_at_ms",
    "priority",
    "payload",
    "result",
    "error",
    "reason",
    "ttl_ms",
    "expected_version",
    "expect_state",
    "name",
    "value",
    "override",
    "owner_flow_id",
    "type",
    "worker",
    "state",
    "states",
    "initial_state",
    "steps",
    "items",
    "signal",
    "if_state",
    "transition_to",
    "idempotent",
    "correlation_id",
    "group_id",
    "wait",
    "wait_state",
    "on_child_failed",
    "on_parent_closed",
    "exhaust_to",
    "success",
    "failure",
    "children",
    "version",
    "query",
    "params",
    "lease_ms",
    "limit",
    "block_ms",
    "return",
    "reclaim_expired",
    "reclaim_ratio",
    "partition_keys",
    "attributes",
    "values",
    "zzz",
    "full",
    "payload_max_bytes",
    "retention_ttl_ms",
    "value_max_bytes",
    "count",
    "from_event",
    "to_event",
    "from_ms",
    "to_ms",
    "from_version",
    "to_version",
    "rev",
    "event",
    "include_cold",
    "consistent_projection",
];

pub(super) const CHILD_KEYS: &[&str] = &[
    "id",
    "type",
    "state",
    "partition_key",
    "payload",
    "correlation_id",
    "run_at_ms",
    "priority",
    "idempotent",
    "retention_ttl_ms",
    "now_ms",
];

pub(super) fn bin(text: &str) -> Value {
    Value::Bin(text.as_bytes().to_vec())
}

pub(super) fn map(entries: Vec<(&str, Value)>) -> Value {
    Value::Map(
        entries
            .into_iter()
            .map(|(k, v)| (k.as_bytes().to_vec(), v))
            .collect(),
    )
}

/// A valid request for `name`, before random edits.
pub(super) fn base(name: &str) -> Vec<(&'static str, Value)> {
    let fenced = |extra: Vec<(&'static str, Value)>| {
        let mut entries = vec![
            ("id", bin("id1")),
            ("partition_key", bin("p1")),
            ("fencing_token", Value::Int(1)),
        ];
        entries.extend(extra);
        entries
    };
    match name {
        "FLOW.CLAIM_DUE" | "FLOW.RECLAIM" => vec![
            ("type", bin("jobs")),
            ("worker", bin("w1")),
            ("state", bin("queued")),
            ("return", bin("jobs")),
        ],
        "FLOW.VALUE.PUT" => vec![
            ("name", bin("v1")),
            ("value", bin("x")),
            ("owner_flow_id", bin("id1")),
            ("partition_key", bin("p1")),
        ],
        "FLOW.TRANSITION" => fenced(vec![("from_state", bin("queued")), ("to_state", bin("s2"))]),
        "FLOW.STEP_CONTINUE" => fenced(vec![
            ("lease_token", bin("tok")),
            ("from_state", bin("queued")),
            ("to_state", bin("s2")),
        ]),
        "FLOW.GET" => vec![("id", bin("id1")), ("partition_key", bin("p1"))],
        "FLOW.HISTORY" => vec![
            ("id", bin("id1")),
            ("partition_key", bin("p1")),
            ("count", Value::Int(10)),
        ],
        "FLOW.CREATE" => vec![
            ("id", bin("id1")),
            ("type", bin("jobs")),
            ("state", bin("queued")),
            ("partition_key", bin("p1")),
        ],
        "FLOW.SIGNAL" => vec![
            ("id", bin("id1")),
            ("partition_key", bin("p1")),
            ("signal", bin("go")),
        ],
        "FLOW.START_AND_CLAIM" => vec![
            ("id", bin("id1")),
            ("type", bin("jobs")),
            ("initial_state", bin("queued")),
            ("worker", bin("w1")),
            ("partition_key", bin("p1")),
        ],
        "FLOW.RUN_STEPS_MANY" => vec![
            ("type", bin("jobs")),
            ("states", Value::Arr(vec![bin("queued"), bin("s2")])),
            ("worker", bin("w1")),
            ("items", Value::Arr(vec![map(vec![("id", bin("id1"))])])),
        ],
        "FLOW.SPAWN_CHILDREN" => vec![
            ("id", bin("id1")),
            ("partition_key", bin("p1")),
            ("group_id", bin("g1")),
            ("fencing_token", Value::Int(1)),
            ("type", bin("jobs")),
            ("success", bin("s2")),
            ("failure", bin("failed")),
            ("children", Value::Arr(vec![map(vec![("id", bin("c1"))])])),
        ],
        "FLOW.QUERY" => vec![
            ("version", bin("FQL1")),
            (
                "query",
                bin("FROM runs WHERE partition_key = @p RETURN COUNT"),
            ),
            ("params", map(vec![("p", bin("p1"))])),
        ],
        _ => fenced(vec![("lease_token", bin("tok"))]),
    }
}
