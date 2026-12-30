//! `prefer_states` (ADR-066).

use super::{Entry, bin, claim, list, prefer, refusal, text};
use crate::commands::flow::Term;
use crate::commands::queue::Preference;

/// A preference of `partitions` and of `states`.
fn both(partitions: &[&str], states: &[&str], window_ms: u64) -> Preference {
    Preference {
        states: states.iter().map(|name| name.as_bytes().to_vec()).collect(),
        ..prefer(partitions, window_ms)
    }
}

#[test]
fn keeps_the_order_and_drops_repeats() {
    assert_eq!(
        claim(&[("prefer_states", list(&["render", "letter", "render"]))]),
        Ok(Some(both(&[], &["render", "letter"], 60_000)))
    );
    assert_eq!(
        claim(&[
            ("states", list(&["plan", "render", "letter"])),
            ("prefer_states", list(&["letter"])),
            ("prefer_window_ms", Term::Int(5)),
        ]),
        Ok(Some(both(&[], &["letter"], 5)))
    );
    assert_eq!(
        claim(&[
            ("state", bin("ANY")),
            ("partition_key", bin("ANY")),
            ("prefer_partitions", list(&["b", "a"])),
            ("prefer_states", list(&["render"])),
        ]),
        Ok(Some(both(&["b", "a"], &["render"], 60_000)))
    );
}

#[test]
fn no_state_is_no_preference() {
    for none in [Term::Nil, Term::List(Vec::new())] {
        assert_eq!(claim(&[("prefer_states", none)]), Ok(None));
    }
}

#[test]
fn a_state_the_claim_does_not_take_from_is_refused_by_name() {
    let outside = |name| {
        format!(
            "ERR flow prefer_states names '{name}', which this claim does not take from; claim \
             state ANY or list it in states"
        )
    };
    let named = |name| ("prefer_states", list(&[name]));
    for scope in [
        ("state", bin("letter")),
        ("states", list(&["letter", "plan"])),
    ] {
        assert_eq!(refusal(&[scope, named("render")]), outside("render"));
    }
    // No due Flow is in `running`, whatever the claim names.
    assert_eq!(refusal(&[named("running")]), outside("running"));
    assert_eq!(
        refusal(&[("states", list(&["queued", "running"])), named("running")]),
        outside("running")
    );
    // A claim takes any state by naming none, and prefers none by that too.
    assert_eq!(refusal(&[named("any")]), outside("any"));
}

#[test]
fn what_is_not_a_short_list_of_names_is_refused() {
    let shape = "ERR flow prefer_states must be a list of non-empty strings";
    for wrong in [bin("a"), list(&["a", ""]), Term::List(vec![Term::Int(1)])] {
        assert_eq!(refusal(&[("prefer_states", wrong)]), shape);
    }
    let names: Vec<String> = (0..17).map(|name| format!("s{name}")).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let (sixteen, _) = names.split_at(16);
    assert_eq!(
        claim(&[("prefer_states", list(sixteen))]),
        Ok(Some(both(&[], sixteen, 60_000)))
    );
    let most = "ERR flow prefer_states exceeds maximum 16";
    assert_eq!(refusal(&[("prefer_states", list(&names))]), most);
    // As many repeats as this are not even looked at.
    assert_eq!(refusal(&[("prefer_states", list(&["a"; 65]))]), most);
}

#[test]
fn both_lists_together_name_at_most_64_pairs() {
    let names: Vec<String> = (0..16).map(|name| format!("n{name}")).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let (eight, _) = names.split_at(8);
    let (nine, _) = names.split_at(9);
    let asked = |partitions, states| -> [Entry<'static>; 3] {
        [
            ("partition_key", bin("ANY")),
            ("prefer_partitions", list(partitions)),
            ("prefer_states", list(states)),
        ]
    };
    assert_eq!(
        claim(&asked(eight, eight)),
        Ok(Some(both(eight, eight, 60_000)))
    );
    assert_eq!(
        refusal(&asked(nine, eight)),
        "ERR flow prefer_partitions times prefer_states exceeds maximum 64"
    );
}

#[test]
fn a_claim_of_expired_leases_alone_prefers_no_state() {
    // Leases that ended are not chosen by state.
    let refused = "ERR flow prefer_states names 'render', which this claim does not take from; \
                   claim state ANY or list it in states";
    assert_eq!(
        text(
            "FLOW.RECLAIM",
            &["jobs", "WORKER", "w", "PREFER_STATES", "1", "render"]
        ),
        Err(refused.to_owned())
    );
}

#[test]
fn the_text_form_counts_its_names() {
    let claim = |words: &[&str]| {
        let all: Vec<&str> = ["jobs", "WORKER", "w"]
            .iter()
            .chain(words)
            .copied()
            .collect();
        text("FLOW.CLAIM_DUE", &all)
    };
    assert_eq!(
        claim(&[
            "PREFER_STATES",
            "2",
            "render",
            "letter",
            "PREFER_PARTITIONS",
            "1",
            "__flow_auto__:7",
            "PREFER_WINDOW_MS",
            "250",
        ]),
        Ok(Some(both(&["__flow_auto__:7"], &["render", "letter"], 250)))
    );
    assert_eq!(claim(&["PREFER_STATES", "0"]), Ok(None));
    assert_eq!(
        claim(&["PREFER_STATES", "2", "render"]),
        Err("ERR flow prefer_states count mismatch".to_owned())
    );
    assert_eq!(
        claim(&["PREFER_STATES", "x", "render"]),
        Err("ERR flow prefer_states must be a count and that many names".to_owned())
    );
}
