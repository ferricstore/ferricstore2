mod states;

use wf_application::commands::flow::claim::MAX_RAW_PREFER_PARTITIONS;
use wf_application::commands::flow::{self, Term, claim};
use wf_application::commands::queue::Preference;

use crate::frame::FLAG_CUSTOM_PAYLOAD;
use crate::request;
use crate::request::{claim_due, claim_scope, fast_claim};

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
    Ok(())
}

#[test]
fn fast_claim_supports_prefer_options_matching_generic() -> Result<(), String> {
    let max_dups = vec![Term::Bin(b"p1".to_vec()); MAX_RAW_PREFER_PARTITIONS];
    let cases: Vec<(&str, Vec<(&str, Term)>)> = vec![
        (
            "FLOW.CLAIM_DUE",
            vec![
                ("type", Term::Bin(b"jobs".to_vec())),
                ("worker", Term::Bin(b"w1".to_vec())),
                ("partition_key", Term::Bin(b"ANY".to_vec())),
                ("prefer_partitions", Term::List(Vec::new())),
            ],
        ),
        (
            "FLOW.CLAIM_DUE",
            vec![
                ("type", Term::Bin(b"jobs".to_vec())),
                ("worker", Term::Bin(b"w1".to_vec())),
                ("prefer_partitions", Term::Nil),
                ("prefer_window_ms", Term::Int(5)),
            ],
        ),
        (
            "FLOW.CLAIM_DUE",
            vec![
                ("type", Term::Bin(b"jobs".to_vec())),
                ("worker", Term::Bin(b"w1".to_vec())),
                ("partition_key", Term::Bin(b"ANY".to_vec())),
                (
                    "prefer_partitions",
                    Term::List(vec![
                        Term::Bin(b"b".to_vec()),
                        Term::Bin(b"a".to_vec()),
                        Term::Bin(b"b".to_vec()),
                    ]),
                ),
                ("prefer_window_ms", Term::Int(250)),
            ],
        ),
        (
            "FLOW.CLAIM_DUE",
            vec![
                ("type", Term::text("jobs")),
                ("worker", Term::text("w1")),
                ("states", Term::List(vec![Term::text("s"), Term::text("t")])),
                ("prefer_states", Term::List(vec![Term::text("t")])),
                (
                    "prefer_partitions",
                    Term::List(vec![Term::text("__flow_auto__:1")]),
                ),
            ],
        ),
        (
            "FLOW.CLAIM_DUE",
            vec![
                ("type", Term::Bin(b"jobs".to_vec())),
                ("worker", Term::Bin(b"w1".to_vec())),
                (
                    "partition_keys",
                    Term::List(vec![
                        Term::Bin(b"a".to_vec()),
                        Term::Bin(b"b".to_vec()),
                        Term::Bin(b"c".to_vec()),
                    ]),
                ),
                (
                    "prefer_partitions",
                    Term::List(vec![Term::Bin(b"c".to_vec())]),
                ),
            ],
        ),
        (
            "FLOW.RECLAIM",
            vec![
                ("type", Term::Bin(b"jobs".to_vec())),
                ("worker", Term::Bin(b"w1".to_vec())),
                ("partition_key", Term::Bin(b"ANY".to_vec())),
                ("prefer_partitions", Term::List(max_dups)),
                ("prefer_window_ms", Term::Int(4_294_967_295)),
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
fn fast_claim_falls_back_on_invalid_or_oversized_preferences() -> Result<(), String> {
    let seventeen: Vec<Term> = (0..17)
        .map(|i| Term::Bin(format!("p{i}").into_bytes()))
        .collect();
    let bad_cases: Vec<Vec<(&str, Term)>> = vec![
        vec![("prefer_partitions", Term::Bin(b"p1".to_vec()))],
        vec![("prefer_states", Term::Bin(b"s1".to_vec()))],
        vec![("prefer_states", Term::List(vec![Term::Bin(Vec::new())]))],
        vec![("prefer_states", Term::List(vec![Term::text("running")]))],
        vec![("prefer_states", Term::List(vec![Term::text("s"); 65]))],
        vec![("prefer_partitions", Term::List(vec![Term::Bin(Vec::new())]))],
        vec![("prefer_partitions", Term::List(vec![Term::Int(1)]))],
        vec![("prefer_partitions", Term::List(seventeen))],
        vec![("prefer_window_ms", Term::Int(0))],
        vec![("prefer_window_ms", Term::Int(-1))],
        vec![("prefer_window_ms", Term::Nil)],
        vec![("prefer_window_ms", Term::Int(4_294_967_296))],
    ];

    for extra in bad_cases {
        let mut entries = vec![
            ("type", Term::Bin(b"jobs".to_vec())),
            ("worker", Term::Bin(b"w1".to_vec())),
            ("partition_key", Term::Bin(b"ANY".to_vec())),
        ];
        entries.extend(extra);
        let body = encode_map(entries)?;
        assert!(fast_claim("FLOW.CLAIM_DUE", &body, false).is_none());
        assert!(parse_generic("FLOW.CLAIM_DUE", &body, false).is_err());
    }

    // >MAX_RAW_PREFER_PARTITIONS duplicate entries fall back and report the max-partitions error.
    let over_raw = encode_map(vec![
        ("type", Term::Bin(b"jobs".to_vec())),
        ("worker", Term::Bin(b"w1".to_vec())),
        ("partition_key", Term::Bin(b"ANY".to_vec())),
        (
            "prefer_partitions",
            Term::List(vec![
                Term::Bin(b"p1".to_vec());
                MAX_RAW_PREFER_PARTITIONS.saturating_add(1)
            ]),
        ),
    ])?;
    assert!(fast_claim("FLOW.CLAIM_DUE", &over_raw, false).is_none());
    let err = parse_generic("FLOW.CLAIM_DUE", &over_raw, false)
        .err()
        .ok_or("expected generic error for oversized duplicate prefer_partitions")?;
    assert_eq!(
        err,
        format!(
            "ERR flow prefer_partitions exceeds maximum {}",
            Preference::MAX_PARTITIONS
        )
    );

    // Outside-scope preference falls back so generic returns exact refusal text.
    let outside = encode_map(vec![
        ("type", Term::Bin(b"jobs".to_vec())),
        ("worker", Term::Bin(b"w1".to_vec())),
        ("partition_key", Term::Bin(b"other".to_vec())),
        (
            "prefer_partitions",
            Term::List(vec![Term::Bin(b"missing".to_vec())]),
        ),
    ])?;
    assert!(fast_claim("FLOW.CLAIM_DUE", &outside, false).is_none());
    let err = parse_generic("FLOW.CLAIM_DUE", &outside, false)
        .err()
        .ok_or("expected generic error for outside-scope prefer_partitions")?;
    assert!(err.contains("names 'missing'"), "{err}");
    Ok(())
}

fn encode_compact_claim_prefer(declared_count: u32, actual_items: usize) -> Vec<u8> {
    let mut out = vec![0x91];
    for bytes in [b"jobs".as_slice(), b"queued", b"worker"] {
        let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
        out.extend_from_slice(&len.to_be_bytes());
        out.extend_from_slice(bytes);
    }
    out.extend_from_slice(&30_000_i64.to_be_bytes());
    out.extend_from_slice(&1_i64.to_be_bytes());
    out.extend_from_slice(&(-1_i64).to_be_bytes());
    out.push(0);
    out.extend_from_slice(&0_i64.to_be_bytes());
    out.extend_from_slice(&i64::MIN.to_be_bytes());
    out.push(1);
    // Partition mode: 0x81 (One("ANY") + PREFERS), default window (-1).
    out.push(0x81);
    out.extend_from_slice(&3_u32.to_be_bytes());
    out.extend_from_slice(b"ANY");
    out.extend_from_slice(&(-1_i64).to_be_bytes());
    out.extend_from_slice(&declared_count.to_be_bytes());
    for _ in 0..actual_items {
        out.extend_from_slice(&2_u32.to_be_bytes());
        out.extend_from_slice(b"p1");
    }
    out
}

#[test]
fn compact_claim_due_caps_raw_prefer_partitions_before_allocating() -> Result<(), String> {
    let cap_u32 = u32::try_from(MAX_RAW_PREFER_PARTITIONS).map_err(|e| e.to_string())?;
    let at_cap = encode_compact_claim_prefer(cap_u32, MAX_RAW_PREFER_PARTITIONS);
    let parsed = claim_due(FLAG_CUSTOM_PAYLOAD, &at_cap).map_err(|e| e.to_string())?;
    let (_, pref) = claim_scope(parsed.partitions, &[], parsed.prefer.as_ref())?;
    let pref = pref.ok_or("expected deduplicated preference")?;
    assert_eq!(pref.partitions.len(), 1);

    let over = MAX_RAW_PREFER_PARTITIONS.saturating_add(1);
    let over_u32 = u32::try_from(over).map_err(|e| e.to_string())?;
    let over_body = encode_compact_claim_prefer(over_u32, over);
    let err = claim_due(FLAG_CUSTOM_PAYLOAD, &over_body)
        .err()
        .ok_or("expected rejection for >64 duplicate prefer_partitions")?;
    assert_eq!(
        err.message(),
        format!(
            "ERR flow prefer_partitions exceeds maximum {}",
            Preference::MAX_PARTITIONS
        )
    );

    let huge_truncated = encode_compact_claim_prefer(4_000_000, 1);
    let err = claim_due(FLAG_CUSTOM_PAYLOAD, &huge_truncated)
        .err()
        .ok_or("expected rejection for huge truncated prefer_partitions")?;
    assert_eq!(
        err.message(),
        "ERR native compact FLOW.CLAIM_DUE payload is invalid"
    );
    Ok(())
}
