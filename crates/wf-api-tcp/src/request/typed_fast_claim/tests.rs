use wf_application::commands::flow::{self, Term, claim};

use crate::request;
use crate::request::fast_claim;

fn encode_map(entries: Vec<(&str, Term)>) -> Result<Vec<u8>, String> {
    let map = Term::Map(
        entries
            .into_iter()
            .map(|(k, v)| (k.as_bytes().to_vec(), v))
            .collect(),
    );
    let mut out = Vec::new();
    map.encode(&mut out)
        .ok_or_else(|| "encode failed".to_owned())?;
    Ok(out)
}

fn parse_generic(
    name: &str,
    body: &[u8],
    client_clock: bool,
) -> Result<claim::ParsedClaim, String> {
    let mut args = request::options(name, body).map_err(|e| e.to_string())?;
    if !client_clock {
        flow::strip_client_time(&mut args);
    }
    claim::parse(name, &args).map_err(|e| e.to_string())
}

#[test]
fn fast_claim_matches_generic_claim_parse() -> Result<(), String> {
    let cases: Vec<(&str, Vec<(&str, Term)>)> = vec![
        (
            "FLOW.CLAIM_DUE",
            vec![
                ("type", Term::Bin(b"jobs".to_vec())),
                ("state", Term::Bin(b"queued".to_vec())),
                ("worker", Term::Bin(b"w1".to_vec())),
                ("lease_ms", Term::Int(15_000)),
                ("limit", Term::Int(8)),
                ("priority", Term::Int(1)),
                ("return", Term::Bin(b"jobs".to_vec())),
                ("partition_key", Term::Bin(b"p1".to_vec())),
                ("reclaim_expired", Term::Bool(true)),
                ("reclaim_ratio", Term::Int(50)),
                ("block_ms", Term::Int(250)),
                ("now_ms", Term::Int(1000)),
            ],
        ),
        (
            "FLOW.CLAIM_DUE",
            vec![
                ("type", Term::Bin(b"jobs".to_vec())),
                (
                    "states",
                    Term::List(vec![
                        Term::Bin(b"s1".to_vec()),
                        Term::Bin(b"s2".to_vec()),
                        Term::Bin(b"s1".to_vec()),
                    ]),
                ),
                ("worker", Term::Bin(b"w2".to_vec())),
                ("return", Term::Bin(b"jobs_compact_state".to_vec())),
                (
                    "partition_keys",
                    Term::List(vec![Term::Bin(b"a".to_vec()), Term::Bin(b"b".to_vec())]),
                ),
            ],
        ),
        (
            "FLOW.CLAIM_DUE",
            vec![
                ("type", Term::Bin(b"jobs".to_vec())),
                ("state", Term::Bin(b"ANY".to_vec())),
                ("worker", Term::Bin(b"w3".to_vec())),
                ("partition_key", Term::Bin(b"ANY".to_vec())),
                ("return", Term::Bin(b"jobs_compact".to_vec())),
                ("priority", Term::Nil),
            ],
        ),
        (
            "FLOW.RECLAIM",
            vec![
                ("type", Term::Bin(b"jobs".to_vec())),
                ("worker", Term::Bin(b"w4".to_vec())),
                ("limit", Term::Int(4)),
                ("return", Term::Bin(b"jobs".to_vec())),
                ("partition_key", Term::Bin(b"GLOBAL".to_vec())),
            ],
        ),
    ];

    for (name, entries) in cases {
        let body = encode_map(entries)?;
        for client_clock in [false, true] {
            let fast = fast_claim(name, &body, client_clock)
                .ok_or_else(|| format!("expected fast claim for {name} clock={client_clock}"))?;
            let generic = parse_generic(name, &body, client_clock)?;
            assert_eq!(fast, generic, "mismatch for {name} clock={client_clock}");
        }
    }
    Ok(())
}

#[test]
fn fast_claim_falls_back_on_edge_cases() -> Result<(), String> {
    // Mutually exclusive partition_key + partition_keys (even when partition_key is nil)
    let both_parts = encode_map(vec![
        ("type", Term::Bin(b"jobs".to_vec())),
        ("worker", Term::Bin(b"w1".to_vec())),
        ("partition_key", Term::Nil),
        (
            "partition_keys",
            Term::List(vec![Term::Bin(b"p1".to_vec())]),
        ),
    ])?;
    assert!(fast_claim("FLOW.CLAIM_DUE", &both_parts, false).is_none());

    // Mutually exclusive state + states
    let both_states = encode_map(vec![
        ("type", Term::Bin(b"jobs".to_vec())),
        ("worker", Term::Bin(b"w1".to_vec())),
        ("state", Term::Bin(b"s1".to_vec())),
        ("states", Term::List(vec![Term::Bin(b"s2".to_vec())])),
    ])?;
    assert!(fast_claim("FLOW.CLAIM_DUE", &both_states, false).is_none());

    // Explicit payload option falls back
    let with_payload = encode_map(vec![
        ("type", Term::Bin(b"jobs".to_vec())),
        ("worker", Term::Bin(b"w1".to_vec())),
        ("payload", Term::Bool(true)),
    ])?;
    assert!(fast_claim("FLOW.CLAIM_DUE", &with_payload, false).is_none());

    // Reserved schedule type falls back
    let reserved = encode_map(vec![
        (
            "type",
            Term::Bin(flow::schedule::SCHEDULE_TYPE.as_bytes().to_vec()),
        ),
        ("worker", Term::Bin(b"w1".to_vec())),
    ])?;
    assert!(fast_claim("FLOW.CLAIM_DUE", &reserved, false).is_none());

    // deadline_ms falls back
    let with_deadline = encode_map(vec![
        ("type", Term::Bin(b"jobs".to_vec())),
        ("worker", Term::Bin(b"w1".to_vec())),
        ("deadline_ms", Term::Int(100)),
    ])?;
    assert!(fast_claim("FLOW.CLAIM_DUE", &with_deadline, false).is_none());

    // Preferred partitions fall back, whatever they hold (ADR-050).
    for (key, value) in [
        (
            "prefer_partitions",
            Term::List(vec![Term::Bin(b"p1".to_vec())]),
        ),
        ("prefer_partitions", Term::Nil),
        ("prefer_window_ms", Term::Int(5)),
    ] {
        let preferring = encode_map(vec![
            ("type", Term::Bin(b"jobs".to_vec())),
            ("worker", Term::Bin(b"w1".to_vec())),
            ("partition_key", Term::Bin(b"ANY".to_vec())),
            (key, value),
        ])?;
        assert!(fast_claim("FLOW.CLAIM_DUE", &preferring, false).is_none());
    }
    Ok(())
}
