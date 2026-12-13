use wf_application::commands::flow;

use crate::codec::Value;
use crate::request;
use crate::request::fast_flow_command;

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

fn parse_generic(name: &str, body: &[u8], client_clock: bool) -> Result<flow::FlowCommand, String> {
    let mut args = request::options(name, body).map_err(|e| e.to_string())?;
    if !client_clock {
        flow::strip_client_time(&mut args);
    }
    flow::parse(name, &args).map_err(|e| e.to_string())
}

#[test]
fn fast_typed_mutations_match_generic_flow_parse() -> Result<(), String> {
    let magic = vec![0xF7, b'F', b'T', 1, 2];
    let cases: Vec<(&str, Vec<(&str, Value)>)> = vec![
        (
            "FLOW.COMPLETE",
            vec![
                ("id", Value::Bin(b"f1".to_vec())),
                ("partition_key", Value::Bin(b"p1".to_vec())),
                ("lease_token", Value::Bin(b"tok".to_vec())),
                ("fencing_token", Value::Int(3)),
                ("payload", Value::Bin(magic.clone())),
                ("result", Value::Bin(b"ok".to_vec())),
                ("ttl_ms", Value::Int(60_000)),
                ("now_ms", Value::Int(1234)),
            ],
        ),
        (
            "FLOW.TRANSITION",
            vec![
                ("id", Value::Bin(b"f2".to_vec())),
                ("partition_key", Value::Bin(b"p1".to_vec())),
                ("fencing_token", Value::Int(4)),
                ("from_state", Value::Bin(b"running".to_vec())),
                ("to_state", Value::Bin(b"step2".to_vec())),
                ("run_at_ms", Value::Int(5000)),
                ("priority", Value::Int(2)),
                ("payload", Value::Bin(b"next".to_vec())),
                ("now_ms", Value::Int(2000)),
            ],
        ),
        (
            "FLOW.RETRY",
            vec![
                ("id", Value::Bin(b"f3".to_vec())),
                ("lease_token", Value::Bin(b"tok-3".to_vec())),
                ("fencing_token", Value::Int(1)),
                ("run_at_ms", Value::Int(9000)),
                ("payload", Value::Bin(b"p".to_vec())),
                ("error", Value::Bin(magic.clone())),
            ],
        ),
        (
            "FLOW.FAIL",
            vec![
                ("id", Value::Bin(b"f4".to_vec())),
                ("partition_key", Value::Bin(b"p2".to_vec())),
                ("lease_token", Value::Bin(b"tok-4".to_vec())),
                ("fencing_token", Value::Int(2)),
                ("error", Value::Bin(b"boom".to_vec())),
                ("ttl_ms", Value::Int(10_000)),
            ],
        ),
        (
            "FLOW.CANCEL",
            vec![
                ("id", Value::Bin(b"f5".to_vec())),
                ("fencing_token", Value::Int(0)),
                ("expected_version", Value::Int(7)),
                ("expect_state", Value::Bin(b"queued".to_vec())),
                ("reason", Value::Bin(b"stop".to_vec())),
                ("ttl_ms", Value::Int(5000)),
            ],
        ),
        (
            "FLOW.VALUE.PUT",
            vec![
                ("value", Value::Bin(magic)),
                ("partition_key", Value::Bin(b"p1".to_vec())),
                ("owner_flow_id", Value::Bin(b"f6".to_vec())),
                ("name", Value::Bin(b"doc".to_vec())),
                ("override", Value::Bool(true)),
                ("now_ms", Value::Int(777)),
            ],
        ),
        (
            "FLOW.VALUE.PUT",
            vec![
                ("value", Value::Bin(b"shared-blob".to_vec())),
                ("owner_flow_id", Value::Bin(b"f7".to_vec())),
                ("ttl_ms", Value::Int(30_000)),
            ],
        ),
    ];

    for (name, entries) in cases {
        let body = encode_map(entries)?;
        for client_clock in [false, true] {
            let fast = fast_flow_command(name, &body, client_clock)
                .ok_or_else(|| format!("expected fast path for {name} clock={client_clock}"))?;
            let generic = parse_generic(name, &body, client_clock)?;
            assert_eq!(fast, generic, "mismatch for {name} clock={client_clock}");
        }
    }
    Ok(())
}

#[test]
fn fast_typed_mutations_fall_back_on_edge_cases() -> Result<(), String> {
    // deadline_ms falls back
    let deadline = encode_map(vec![
        ("id", Value::Bin(b"f1".to_vec())),
        ("lease_token", Value::Bin(b"tok".to_vec())),
        ("fencing_token", Value::Int(1)),
        ("deadline_ms", Value::Int(999)),
    ])?;
    assert!(fast_flow_command("FLOW.COMPLETE", &deadline, false).is_none());

    // Nil on strict integer field falls back for exact Opts error
    let nil_ttl = encode_map(vec![
        ("id", Value::Bin(b"f1".to_vec())),
        ("lease_token", Value::Bin(b"tok".to_vec())),
        ("fencing_token", Value::Int(1)),
        ("ttl_ms", Value::Nil),
    ])?;
    assert!(fast_flow_command("FLOW.COMPLETE", &nil_ttl, false).is_none());

    // Transition to "running" falls back
    let to_running = encode_map(vec![
        ("id", Value::Bin(b"f1".to_vec())),
        ("fencing_token", Value::Int(1)),
        ("from_state", Value::Bin(b"queued".to_vec())),
        ("to_state", Value::Bin(b"running".to_vec())),
    ])?;
    assert!(fast_flow_command("FLOW.TRANSITION", &to_running, false).is_none());

    // Named FLOW.VALUE.PUT with ttl_ms falls back
    let named_ttl = encode_map(vec![
        ("value", Value::Bin(b"x".to_vec())),
        ("owner_flow_id", Value::Bin(b"f1".to_vec())),
        ("name", Value::Bin(b"n".to_vec())),
        ("ttl_ms", Value::Int(1000)),
    ])?;
    assert!(fast_flow_command("FLOW.VALUE.PUT", &named_ttl, false).is_none());

    // Non-binary value on FLOW.VALUE.PUT falls back
    let int_val = encode_map(vec![("value", Value::Int(42))])?;
    assert!(fast_flow_command("FLOW.VALUE.PUT", &int_val, false).is_none());
    Ok(())
}

/// A `now_ms` above `i64::MAX` is a frame the generic decoder refuses, so a
/// fast decoder must not accept it, even on a connection that ignores
/// client time.
#[test]
fn fast_decoders_leave_an_out_of_range_now_ms_to_the_generic_parser() -> Result<(), String> {
    let cases: [(&str, Vec<(&str, Value)>); 3] = [
        (
            "FLOW.COMPLETE",
            vec![
                ("id", Value::Bin(b"f1".to_vec())),
                ("lease_token", Value::Bin(b"tok".to_vec())),
                ("fencing_token", Value::Int(1)),
            ],
        ),
        (
            "FLOW.CANCEL",
            vec![
                ("id", Value::Bin(b"f1".to_vec())),
                ("fencing_token", Value::Int(1)),
            ],
        ),
        (
            "FLOW.CREATE",
            vec![
                ("id", Value::Bin(b"f1".to_vec())),
                ("type", Value::Bin(b"jobs".to_vec())),
                ("state", Value::Bin(b"queued".to_vec())),
            ],
        ),
    ];
    for (name, mut entries) in cases {
        entries.push(("now_ms", Value::Unsigned(u64::MAX)));
        let body = encode_map(entries)?;
        assert!(request::options(name, &body).is_err(), "{name}");
        for client_clock in [false, true] {
            assert!(
                fast_flow_command(name, &body, client_clock).is_none(),
                "{name} clock={client_clock}"
            );
        }
    }
    Ok(())
}
