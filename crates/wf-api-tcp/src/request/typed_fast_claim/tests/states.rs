//! `prefer_states` (ADR-066): the fast reader takes what the general one takes
//! and leaves it what is to be refused.

use super::{Term, encode_map, fast_claim, parse_generic};

fn numbered(count: usize) -> Term {
    let names = (0..count).map(|index| Term::text(&format!("n{index}")));
    Term::List(names.collect())
}

fn body(extra: Vec<(&str, Term)>) -> Result<Vec<u8>, String> {
    let mut entries = vec![
        ("type", Term::text("jobs")),
        ("worker", Term::text("w1")),
        ("partition_key", Term::text("ANY")),
    ];
    entries.extend(extra);
    encode_map(entries)
}

#[test]
fn both_readers_take_the_same() -> Result<(), String> {
    for extra in [
        vec![("prefer_states", Term::Nil)],
        vec![("prefer_states", Term::List(Vec::new()))],
        vec![("prefer_states", numbered(16))],
        vec![
            ("prefer_states", numbered(8)),
            ("prefer_partitions", numbered(8)),
        ],
        vec![
            ("prefer_states", Term::Nil),
            ("prefer_partitions", numbered(16)),
        ],
    ] {
        let shown = format!("{extra:?}");
        let body = body(extra)?;
        let fast = fast_claim("FLOW.CLAIM_DUE", &body, false);
        let general = parse_generic("FLOW.CLAIM_DUE", &body, false)?;
        assert_eq!(fast, Some(general), "{shown}");
    }
    Ok(())
}

#[test]
fn what_is_refused_is_left_to_the_general_reader() -> Result<(), String> {
    let pairs = vec![
        ("prefer_states", numbered(9)),
        ("prefer_partitions", numbered(8)),
    ];
    let state = vec![("prefer_states", numbered(1))];
    for (command, extra, refusal) in [
        ("FLOW.CLAIM_DUE", pairs, "exceeds maximum 64"),
        // It takes expired leases alone, and they have no state of their own.
        ("FLOW.RECLAIM", state, "names 'n0'"),
    ] {
        let body = body(extra)?;
        assert!(fast_claim(command, &body, false).is_none(), "{command}");
        let general = parse_generic(command, &body, false).err();
        let general = general.unwrap_or_default();
        assert!(general.contains(refusal), "{command}: {general}");
    }
    Ok(())
}
