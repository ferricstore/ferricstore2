//! Randomized differential check: every request any typed fast decoder
//! accepts must parse to the same command through its generic parser.

mod corpus;

use std::collections::BTreeMap;

use wf_application::commands::flow::{self, claim};

use crate::codec::Value;
use crate::request::{self, fast_claim, fast_flow_command};

use corpus::{BINS, CHILD_KEYS, INTS, KEYS, NAMES, UNSIGNED, base, bin, map};

/// Xorshift; deterministic so a failure replays.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        let n = u64::try_from(n.max(1)).unwrap_or(u64::MAX);
        usize::try_from(self.next() % n).unwrap_or(0)
    }

    fn pick<T: Copy>(&mut self, items: &[T], fallback: T) -> T {
        let index = self.below(items.len());
        items.get(index).copied().unwrap_or(fallback)
    }
}

fn random_value(rng: &mut Rng) -> Value {
    match rng.below(11) {
        0 => Value::Nil,
        1 => Value::Bool(rng.below(2) == 0),
        2 => Value::Int(rng.pick(INTS, 0)),
        3 => Value::Unsigned(rng.pick(UNSIGNED, 0)),
        4 => Value::Float(1.0),
        5 => {
            let count = rng.below(4);
            Value::Arr((0..count).map(|_| bin(rng.pick(BINS, ""))).collect())
        }
        6 => Value::Map(Vec::new()),
        7 => Value::Bin(vec![b'w'; rng.pick(&[64_usize, 65, 256, 257], 1)]),
        8 => Value::Float(f64::NAN),
        9 => map(vec![
            ("success", bin(rng.pick(BINS, "s2"))),
            ("failure", bin(rng.pick(BINS, "failed"))),
        ]),
        _ => bin(rng.pick(BINS, "")),
    }
}

/// Removes, replaces, adds, or mutates nested maps inside `entries`.
fn mutate(rng: &mut Rng, entries: &mut Vec<(&'static str, Value)>) {
    for _ in 0..rng.below(5) {
        let index = rng.below(entries.len());
        match rng.below(5) {
            0 if index < entries.len() => {
                entries.remove(index);
            }
            1 => {
                if let Some(entry) = entries.get_mut(index) {
                    entry.1 = random_value(rng);
                }
            }
            2 => mutate_nested(rng, entries),
            _ => {
                let key = rng.pick(KEYS, "zzz");
                entries.push((key, random_value(rng)));
            }
        }
    }
}

fn mutate_nested(rng: &mut Rng, entries: &mut [(&'static str, Value)]) {
    for (key, value) in entries {
        match (*key, value) {
            ("children" | "items", Value::Arr(list)) => {
                if let Some(Value::Map(child)) = list.first_mut() {
                    let k = rng.pick(CHILD_KEYS, "id");
                    child.push((k.as_bytes().to_vec(), random_value(rng)));
                }
            }
            ("params", Value::Map(params)) => {
                let k = rng.pick(&["p", "q", "r"], "p");
                params.push((k.as_bytes().to_vec(), random_value(rng)));
            }
            ("exhaust_to", Value::Map(exhaust)) => {
                let k = rng.pick(&["success", "failure", "extra"], "success");
                exhaust.push((k.as_bytes().to_vec(), random_value(rng)));
            }
            _ => {}
        }
    }
}

fn encode(entries: &[(&str, Value)]) -> Result<Vec<u8>, String> {
    let map = Value::Map(
        entries
            .iter()
            .map(|(key, value)| (key.as_bytes().to_vec(), value.clone()))
            .collect(),
    );
    let mut out = Vec::new();
    map.encode(&mut out).map_err(|error| format!("{error:?}"))?;
    Ok(out)
}

fn generic_args(name: &str, body: &[u8], clock: bool) -> Option<flow::Term> {
    let mut args = request::options(name, body).ok()?;
    if !clock {
        flow::strip_client_time(&mut args);
    }
    Some(args)
}

/// `None` when the fast decoder leaves the frame to the generic parser,
/// `Some(Ok)` when both agree, `Some(Err)` with both results otherwise.
fn compare(name: &str, body: &[u8], clock: bool) -> Option<Result<(), String>> {
    if name == "FLOW.CLAIM_DUE" || name == "FLOW.RECLAIM" {
        let fast = fast_claim(name, body, clock)?;
        let generic = generic_args(name, body, clock).map(|args| claim::parse(name, &args));
        return Some(match &generic {
            Some(Ok(parsed)) if *parsed == fast => Ok(()),
            _ => Err(format!("fast={fast:?} generic={generic:?}")),
        });
    }
    let fast = fast_flow_command(name, body, clock)?;
    let generic = generic_args(name, body, clock).map(|args| flow::parse(name, &args));
    Some(match &generic {
        Some(Ok(parsed)) if *parsed == fast => Ok(()),
        _ => Err(format!("fast={fast:?} generic={generic:?}")),
    })
}

fn record_result<'a>(
    name: &'a str,
    clock: bool,
    entries: &[(&str, Value)],
    result: Option<Result<(), String>>,
    accepted: &mut BTreeMap<&'a str, u64>,
    by_name: &mut BTreeMap<&'a str, (usize, String)>,
    total_failures: &mut usize,
) {
    match result {
        None => {}
        Some(Ok(())) => {
            let count = accepted.entry(name).or_default();
            *count = count.saturating_add(1);
        }
        Some(Err(detail)) => {
            *total_failures = total_failures.saturating_add(1);
            let entry = by_name
                .entry(name)
                .or_insert_with(|| (0, format!("{name} clock={clock} {entries:?}\n  {detail}")));
            entry.0 = entry.0.saturating_add(1);
        }
    }
}

#[test]
fn fast_decoders_agree_with_generic_parsers_on_random_requests() -> Result<(), String> {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let mut accepted = BTreeMap::<&str, u64>::new();
    let mut by_name = BTreeMap::<&str, (usize, String)>::new();
    let mut total_failures = 0_usize;
    for _ in 0..200_000 {
        let name = rng.pick(NAMES, "FLOW.GET");
        let mut entries = base(name);
        mutate(&mut rng, &mut entries);
        let body = encode(&entries)?;
        for clock in [false, true] {
            let result = compare(name, &body, clock);
            record_result(
                name,
                clock,
                &entries,
                result,
                &mut accepted,
                &mut by_name,
                &mut total_failures,
            );
        }
    }
    if total_failures > 0 {
        let summary: Vec<String> = by_name
            .into_iter()
            .map(|(name, (n, first))| format!("=== {name}: {n} failures; first:\n{first}"))
            .collect();
        return Err(format!(
            "{total_failures} disagreements across {} decoders:\n{}",
            summary.len(),
            summary.join("\n")
        ));
    }
    // Each decoder must take a fair share of the random frames, or the check
    // proves nothing about it.
    match NAMES
        .iter()
        .find(|name| accepted.get(*name).copied().unwrap_or(0) < 1_000)
    {
        Some(name) => Err(format!("{name} accepted too few frames: {accepted:?}")),
        None => Ok(()),
    }
}

#[test]
fn fast_release_edge_cases_match_generic_or_fall_back() -> Result<(), String> {
    let name = "FLOW.RELEASE";
    let magic = vec![0xF7, b'F', b'T', 1, 2];
    for reason in [
        Value::Nil,
        Value::Bin(b"a".to_vec()),
        Value::Bin(vec![b'r'; 64]),
        Value::Bin(magic),
    ] {
        let entries = vec![
            ("id", bin("id1")),
            ("partition_key", bin("p1")),
            ("lease_token", bin("tok")),
            ("fencing_token", Value::Int(3)),
            ("run_at_ms", Value::Int(5_000)),
            ("reason", reason),
        ];
        let body = encode(&entries)?;
        for clock in [false, true] {
            let result = compare(name, &body, clock)
                .ok_or_else(|| format!("expected fast FLOW.RELEASE for clock={clock}"))?;
            result?;
        }
    }

    for bad in [
        vec![
            ("id", bin("__ferricstore_schedule__:s1")),
            ("lease_token", bin("tok")),
            ("fencing_token", Value::Int(1)),
        ],
        vec![
            ("id", bin("id1")),
            ("lease_token", bin("tok")),
            ("fencing_token", Value::Int(1)),
            ("reason", bin("")),
        ],
        vec![
            ("id", bin("id1")),
            ("lease_token", bin("tok")),
            ("fencing_token", Value::Int(1)),
            ("reason", Value::Bin(vec![b'r'; 65])),
        ],
        vec![
            ("id", bin("id1")),
            ("lease_token", bin("tok")),
            ("fencing_token", Value::Int(1)),
            ("payload", bin("unexpected")),
        ],
    ] {
        let body = encode(&bad)?;
        for clock in [false, true] {
            assert!(fast_flow_command(name, &body, clock).is_none());
        }
    }
    Ok(())
}

#[test]
fn fast_release_agrees_with_generic_parser_on_random_requests() -> Result<(), String> {
    let name = "FLOW.RELEASE";
    let mut rng = Rng(0x517C_C1B7_2722_0A95);
    let mut accepted = BTreeMap::<&str, u64>::new();
    let mut by_name = BTreeMap::<&str, (usize, String)>::new();
    let mut total_failures = 0_usize;
    for _ in 0..20_000 {
        let mut entries = vec![
            ("id", bin("id1")),
            ("partition_key", bin("p1")),
            ("lease_token", bin("tok")),
            ("fencing_token", Value::Int(1)),
        ];
        mutate(&mut rng, &mut entries);
        let body = encode(&entries)?;
        for clock in [false, true] {
            let result = compare(name, &body, clock);
            record_result(
                name,
                clock,
                &entries,
                result,
                &mut accepted,
                &mut by_name,
                &mut total_failures,
            );
        }
    }
    if total_failures > 0 {
        let detail = by_name
            .into_values()
            .map(|(n, first)| format!("{n} failures; first:\n{first}"))
            .collect::<Vec<_>>()
            .join("\n");
        return Err(format!("FLOW.RELEASE disagreements:\n{detail}"));
    }
    let count = accepted.get(name).copied().unwrap_or(0);
    if count < 1_000 {
        return Err(format!("FLOW.RELEASE accepted too few frames: {count}"));
    }
    Ok(())
}
