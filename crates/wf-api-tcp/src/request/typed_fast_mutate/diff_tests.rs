//! Randomized differential check: every request a fast decoder accepts must
//! parse to the same command through the generic parser.

use std::collections::BTreeMap;

use wf_application::commands::flow::{self, claim};

use crate::codec::Value;
use crate::request::{self, fast_claim, fast_flow_command};

/// The fast decoders checked here; each must agree with its generic parser.
const NAMES: &[&str] = &[
    "FLOW.COMPLETE",
    "FLOW.TRANSITION",
    "FLOW.RETRY",
    "FLOW.FAIL",
    "FLOW.CANCEL",
    "FLOW.VALUE.PUT",
    "FLOW.CLAIM_DUE",
    "FLOW.RECLAIM",
    "FLOW.GET",
];

const BINS: &[&str] = &[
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
    "jobs",
    "JOBS",
    "records",
    "full",
    "jobs_compact",
    "jobs_compact_state",
    "jobs_compact_attrs",
    "__ferricstore_schedule__:x",
    "__flow_auto__:3",
    "tok",
    "w1",
];

const INTS: &[i64] = &[
    0,
    -1,
    1,
    3,
    100,
    101,
    255,
    256,
    10_000,
    10_001,
    30_000,
    4_294_967_296,
    9_007_199_254_740_991,
    9_007_199_254_740_992,
    i64::MAX,
];

const UNSIGNED: &[u64] = &[
    0,
    1,
    100,
    10_001,
    9_007_199_254_740_991,
    9_007_199_254_740_992,
    u64::MAX,
];

const KEYS: &[&str] = &[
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
    "name",
    "value",
    "override",
    "owner_flow_id",
    "type",
    "worker",
    "state",
    "states",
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
];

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

fn bin(text: &str) -> Value {
    Value::Bin(text.as_bytes().to_vec())
}

fn random_value(rng: &mut Rng) -> Value {
    match rng.below(9) {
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
        _ => bin(rng.pick(BINS, "")),
    }
}

/// A valid request for `name`, before random edits.
fn base(name: &str) -> Vec<(&'static str, Value)> {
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
        "FLOW.GET" => vec![("id", bin("id1")), ("partition_key", bin("p1"))],
        _ => fenced(vec![("lease_token", bin("tok"))]),
    }
}

/// Removes, replaces or adds up to four entries.
fn mutate(rng: &mut Rng, entries: &mut Vec<(&'static str, Value)>) {
    for _ in 0..rng.below(5) {
        let index = rng.below(entries.len());
        match rng.below(4) {
            0 if index < entries.len() => {
                entries.remove(index);
            }
            1 => {
                if let Some(entry) = entries.get_mut(index) {
                    entry.1 = random_value(rng);
                }
            }
            _ => {
                let key = rng.pick(KEYS, "zzz");
                entries.push((key, random_value(rng)));
            }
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

#[test]
fn fast_decoders_agree_with_generic_parsers_on_random_requests() -> Result<(), String> {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let mut accepted = BTreeMap::<&str, u64>::new();
    let mut failures = Vec::new();
    for _ in 0..100_000 {
        let name = rng.pick(NAMES, "FLOW.GET");
        let mut entries = base(name);
        mutate(&mut rng, &mut entries);
        let body = encode(&entries)?;
        for clock in [false, true] {
            match compare(name, &body, clock) {
                None => {}
                Some(Ok(())) => {
                    let count = accepted.entry(name).or_default();
                    *count = count.saturating_add(1);
                }
                Some(Err(detail)) => {
                    failures.push(format!("{name} clock={clock} {entries:?}\n  {detail}"));
                }
            }
        }
    }
    if let Some(first) = failures.first() {
        return Err(format!("{} disagreements; first:\n{first}", failures.len()));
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
