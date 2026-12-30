//! The bucket of a Flow without a partition (ADR-062).

use crate::commands::flow::term::map;
use crate::commands::flow::{Term, claim};

use super::{TestResult, claimed, create, keys, same_keys, strings, text, visit_claimed, visited};

/// A Flow without a partition is in one of 256 buckets, which replies name.
/// Naming it is naming none: a pattern that takes the bucket's name says
/// nothing of the Flows in it.
#[test]
fn the_bucket_of_a_flow_without_a_partition_is_no_key() -> TestResult {
    const BUCKET: &str = "__flow_auto__:239";
    let effect = || {
        vec![
            ("id", text("f1")),
            ("lease_token", text("w:1:1")),
            ("effect_key", text("e")),
            ("effect_type", text("mail")),
        ]
    };
    let cancel = vec![("id", text("f1")), ("fencing_token", Term::Int(1))];
    let child = map(vec![("id", text("c1")), ("type", text("jobs"))]);
    let spawn = vec![
        ("id", text("f1")),
        ("group_id", text("g")),
        (
            "exhaust_to",
            map(vec![("success", text("s")), ("failure", text("f"))]),
        ),
        ("children", Term::List(vec![child])),
        ("lease_token", text("w:1:1")),
        ("fencing_token", Term::Int(1)),
    ];
    let schedule = |target: Vec<(&str, Term)>| {
        let mut all = vec![("type", text("jobs"))];
        all.extend(target);
        vec![
            ("id", text("s1")),
            ("kind", text("one_shot")),
            ("delay_ms", Term::Int(1_000)),
            ("target", map(all)),
        ]
    };
    for (name, mut entries, expected) in [
        ("FLOW.CREATE", create("f1", None), vec!["f1"]),
        ("FLOW.GET", vec![("id", text("f1"))], vec!["*"]),
        ("FLOW.HISTORY", vec![("id", text("f1"))], vec!["*"]),
        ("FLOW.CANCEL", cancel, vec!["f1"]),
        ("FLOW.EFFECT.RESERVE", effect(), vec!["f1"]),
        ("FLOW.SPAWN_CHILDREN", spawn, vec!["f1", "c1"]),
        ("FLOW.INFO", vec![("type", text("jobs"))], vec!["*"]),
        ("FLOW.VALUE.PUT", vec![("value", text("v"))], vec!["*"]),
    ] {
        entries.push(("partition_key", text(BUCKET)));
        assert_eq!(keys(name, entries)?, expected, "{name}");
    }
    let bucket = || ("partition_key", text(BUCKET));
    let to_flow = schedule(vec![("id", text("f9")), bucket()]);
    assert_eq!(keys("FLOW.SCHEDULE.CREATE", to_flow)?, ["s1", "f9"]);
    let to_any = schedule(vec![bucket()]);
    assert_eq!(keys("FLOW.SCHEDULE.CREATE", to_any)?, ["s1", "*"]);

    let claim = claim::parse(
        "FLOW.CLAIM_DUE",
        &map(vec![
            ("type", text("jobs")),
            ("worker", text("w")),
            (
                "partition_keys",
                Term::List(vec![text("p:1"), text(BUCKET)]),
            ),
        ]),
    )?;
    assert_eq!(strings(&claimed(&claim.request)), ["p:1", "*"]);
    same_keys(
        visited(|emit| visit_claimed(&claim.request, emit)),
        strings(&claimed(&claim.request)),
    )?;
    // A bucket there is none of is a partition as any other.
    let named = create("f1", Some("__flow_auto__:256"));
    assert_eq!(keys("FLOW.CREATE", named)?, ["__flow_auto__:256"]);
    Ok(())
}
