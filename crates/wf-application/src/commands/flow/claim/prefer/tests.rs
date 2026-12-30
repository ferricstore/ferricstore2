//! `prefer_partitions` and `prefer_window_ms` (ADR-050): what a claim may
//! name, in a map and in the text form.

use super::super::parse as parse_claim;
use super::{Asked, Scope, preference};
use crate::commands::flow::text::{self, Parsed};
use crate::commands::flow::{FlowError, Term};
use crate::commands::queue::{Partition, Preference};

mod states;

type Entry<'a> = (&'a str, Term);

fn bin(text: &str) -> Term {
    Term::text(text)
}

fn list(names: &[&str]) -> Term {
    Term::List(names.iter().map(|name| bin(name)).collect())
}

fn claim(entries: &[Entry<'_>]) -> Result<Option<Preference>, FlowError> {
    let map = [("type", bin("jobs")), ("worker", bin("w"))]
        .iter()
        .chain(entries)
        .map(|(key, value)| (key.as_bytes().to_vec(), value.clone()))
        .collect();
    parse_claim("FLOW.CLAIM_DUE", &Term::Map(map))
        .map(|parsed| parsed.request.prefer.map(|prefer| *prefer))
}

fn refusal(entries: &[Entry<'_>]) -> String {
    match claim(entries) {
        Err(error) => error.to_string(),
        Ok(prefer) => format!("accepted {prefer:?}"),
    }
}

fn prefer(names: &[&str], window_ms: u64) -> Preference {
    Preference {
        partitions: names
            .iter()
            .map(|name| Partition::parse(name.as_bytes()))
            .collect(),
        states: Vec::new(),
        window_ms,
        from_ms: None,
    }
}

#[test]
fn keeps_the_order_and_drops_repeats() {
    assert_eq!(
        claim(&[
            ("partition_key", bin("ANY")),
            ("prefer_partitions", list(&["b", "a", "b"])),
        ]),
        Ok(Some(prefer(&["b", "a"], 60_000)))
    );
    assert_eq!(
        claim(&[
            ("partition_keys", list(&["a", "b", "c"])),
            ("prefer_partitions", list(&["c"])),
            ("prefer_window_ms", Term::Int(5)),
        ]),
        Ok(Some(prefer(&["c"], 5)))
    );
    // Without a partition key the scope is the auto partitions.
    assert_eq!(
        claim(&[("prefer_partitions", list(&["__flow_auto__:7"]))]),
        Ok(Some(prefer(&["__flow_auto__:7"], 60_000)))
    );
}

#[test]
fn no_partition_is_no_preference() {
    for none in [Term::Nil, Term::List(Vec::new())] {
        assert_eq!(claim(&[("prefer_partitions", none)]), Ok(None));
    }
    assert_eq!(claim(&[("prefer_window_ms", Term::Int(5))]), Ok(None));
}

#[test]
fn a_partition_outside_the_claim_is_refused_by_name() {
    let outside = "ERR flow prefer_partitions names 'model-a', which this claim does not take \
                   from; claim partition_key ANY or list it in partition_keys";
    let named = ("prefer_partitions", list(&["model-a"]));
    assert_eq!(refusal(std::slice::from_ref(&named)), outside);
    for scope in [
        ("partition_key", bin("model-b")),
        ("partition_key", bin("GLOBAL")),
        ("partition_keys", list(&["model-b", "model-c"])),
    ] {
        assert_eq!(refusal(&[scope, named.clone()]), outside);
    }
}

#[test]
fn what_is_not_a_short_list_of_names_is_refused() {
    let any = ("partition_key", bin("ANY"));
    let shape = "ERR flow prefer_partitions must be a list of non-empty strings";
    for wrong in [bin("a"), list(&["a", ""]), Term::List(vec![Term::Int(1)])] {
        assert_eq!(refusal(&[any.clone(), ("prefer_partitions", wrong)]), shape);
    }
    let names: Vec<String> = (0..17).map(|name| format!("p{name}")).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let (sixteen, _) = names.split_at(16);
    assert_eq!(
        claim(&[any.clone(), ("prefer_partitions", list(sixteen))]),
        Ok(Some(prefer(sixteen, 60_000)))
    );
    assert_eq!(
        refusal(&[any, ("prefer_partitions", list(&names))]),
        "ERR flow prefer_partitions exceeds maximum 16"
    );
}

#[test]
fn a_window_is_some_time_and_not_past_the_longest() {
    let base = [
        ("partition_key", bin("ANY")),
        ("prefer_partitions", list(&["a"])),
    ];
    let with = |window| {
        let mut entries = base.to_vec();
        entries.push(("prefer_window_ms", Term::Int(window)));
        entries
    };
    assert_eq!(
        claim(&with(4_294_967_295)),
        Ok(Some(prefer(&["a"], 4_294_967_295)))
    );
    assert_eq!(
        refusal(&with(4_294_967_296)),
        "ERR flow prefer_window_ms exceeds maximum 4294967295"
    );
    for wrong in [0, -1] {
        assert_eq!(
            refusal(&with(wrong)),
            "ERR flow prefer_window_ms must be a positive integer"
        );
    }
    // The compact form checks the same number itself.
    let scope: Scope = (None, true);
    let asked = Asked {
        partitions: &[b"a".to_vec()],
        window_ms: Some(0),
        ..Asked::default()
    };
    assert!(preference(&asked, &scope, &[]).is_err());
}

#[test]
fn preferred_partitions_do_not_count_in_the_filter_footprint() {
    let states: Vec<String> = (0..64).map(|state| format!("s{state}")).collect();
    let states: Vec<&str> = states.iter().map(String::as_str).collect();
    assert_eq!(
        claim(&[
            ("states", list(&states)),
            ("partition_key", bin("ANY")),
            ("prefer_partitions", list(&["a", "b"])),
        ]),
        Ok(Some(prefer(&["a", "b"], 60_000)))
    );
}

#[test]
fn reclaim_takes_the_same_options() {
    let map = [
        ("type", bin("jobs")),
        ("worker", bin("w")),
        ("partition_key", bin("ANY")),
        ("prefer_partitions", list(&["a"])),
    ]
    .into_iter()
    .map(|(key, value)| (key.as_bytes().to_vec(), value))
    .collect();
    let parsed = parse_claim("FLOW.RECLAIM", &Term::Map(map))
        .map(|parsed| parsed.request.prefer.map(|prefer| *prefer));
    assert_eq!(parsed, Ok(Some(prefer(&["a"], 60_000))));
}

fn text(command: &str, words: &[&str]) -> Result<Option<Preference>, String> {
    let words: Vec<Term> = words.iter().map(|word| bin(word)).collect();
    match text::parse(command.as_bytes(), &words) {
        Ok(Parsed::Claim(name, args)) => parse_claim(name, &args)
            .map(|parsed| parsed.request.prefer.map(|prefer| *prefer))
            .map_err(|error| error.to_string()),
        Ok(Parsed::Command(other)) => Err(format!("not a claim: {other:?}")),
        Err(error) => Err(error.to_string()),
    }
}

#[test]
fn the_text_form_counts_its_names() {
    for command in ["FLOW.CLAIM_DUE", "FLOW.RECLAIM"] {
        assert_eq!(
            text(
                command,
                &[
                    "jobs",
                    "PARTITION",
                    "ANY",
                    "PREFER_PARTITIONS",
                    "2",
                    "b",
                    "a",
                    "WORKER",
                    "w",
                    "prefer_window_ms",
                    "250",
                ]
            ),
            Ok(Some(prefer(&["b", "a"], 250)))
        );
        assert_eq!(
            text(command, &["jobs", "WORKER", "w", "PREFER_PARTITIONS", "0"]),
            Ok(None)
        );
        assert_eq!(
            text(
                command,
                &["jobs", "WORKER", "w", "PREFER_PARTITIONS", "2", "a"]
            ),
            Err("ERR flow prefer_partitions count mismatch".to_owned())
        );
        assert_eq!(
            text(
                command,
                &["jobs", "WORKER", "w", "PREFER_PARTITIONS", "x", "a"]
            ),
            Err("ERR flow prefer_partitions must be a count and that many names".to_owned())
        );
    }
}
