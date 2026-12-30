//! The keys each command touches, as Elixir's ACL checks them.

use crate::commands::flow::claim;
use crate::commands::flow::term::map;
use crate::commands::flow::{self, Term};
use crate::commands::queue::{CompleteFlow, CreateFlows, NewFlow};

use super::super::{Grant, KeyPattern, KeyRules, Refusal};
use super::{
    Access, access, claimed, completed, created, flow as flow_keys, visit_claimed, visit_completed,
    visit_created, visit_flow,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn text(value: &str) -> Term {
    Term::text(value)
}

fn strings(keys: &[&[u8]]) -> Vec<String> {
    keys.iter()
        .map(|key| String::from_utf8_lossy(key).into_owned())
        .collect()
}

/// What a visitor emits, in order.
fn visited(
    visit: impl FnOnce(&mut dyn FnMut(&[u8]) -> Result<(), Refusal>) -> Result<(), Refusal>,
) -> TestResult<Vec<String>> {
    let mut seen = Vec::new();
    visit(&mut |key| {
        seen.push(String::from_utf8_lossy(key).into_owned());
        Ok(())
    })
    .map_err(|refusal| format!("a collecting visitor refused: {refusal:?}"))?;
    Ok(seen)
}

/// The same keys, in any order: the ACL checks each key alike, so only the
/// first refusal's text can depend on the order.
fn same_keys(visited: TestResult<Vec<String>>, mut listed: Vec<String>) -> TestResult {
    let mut visited = visited?;
    visited.sort();
    listed.sort();
    if visited == listed {
        Ok(())
    } else {
        Err(format!("the visitor touched {visited:?}, the list names {listed:?}").into())
    }
}

/// The keys `name` with these options touches, as listed and as the ACL
/// visits them.
fn keys(name: &str, entries: Vec<(&str, Term)>) -> TestResult<Vec<String>> {
    let command = flow::parse(name, &map(entries))?;
    let listed = strings(&flow_keys(&command));
    same_keys(visited(|emit| visit_flow(&command, emit)), listed.clone())?;
    Ok(listed)
}

fn create(id: &str, partition: Option<&str>) -> Vec<(&'static str, Term)> {
    let mut entries = vec![
        ("id", text(id)),
        ("type", text("jobs")),
        ("state", text("queued")),
    ];
    if let Some(partition) = partition {
        entries.push(("partition_key", text(partition)));
    }
    entries
}

#[test]
fn a_flow_s_key_is_its_partition_or_its_id() -> TestResult {
    assert_eq!(keys("FLOW.CREATE", create("f1", Some("p:1")))?, ["p:1"]);
    assert_eq!(keys("FLOW.CREATE", create("f1", None))?, ["f1"]);
    assert_eq!(
        keys("FLOW.CREATE", create("f1", Some("global")))?,
        ["*"],
        "GLOBAL is every partition"
    );
    // A read without a partition touches `*`, as Elixir's.
    assert_eq!(keys("FLOW.GET", vec![("id", text("f1"))])?, ["*"]);
    assert_eq!(
        keys(
            "FLOW.GET",
            vec![("id", text("f1")), ("partition_key", text("p:1"))]
        )?,
        ["p:1"]
    );
    assert_eq!(
        keys("FLOW.POLICY.GET", vec![("type", text("jobs"))])?,
        ["jobs"],
        "a policy by its type"
    );
    Ok(())
}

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

/// An empty name is routed as a partition of that name, so it is its key: an
/// id the caller may use does not stand in for it.
#[test]
fn an_empty_partition_is_a_key_of_its_own() -> TestResult {
    let read = vec![
        ("id", text("p:1")),
        ("partition_key", text("")),
        ("effect_key", text("e")),
    ];
    assert_eq!(keys("FLOW.EFFECT.GET", read)?, [""]);
    let flows = vec![CompleteFlow {
        id: b"p:1".to_vec(),
        partition: Some(Vec::new()),
        lease_token: b"w:1:1".to_vec(),
        fence: 1,
        result: None,
    }];
    assert_eq!(completed(&flows), [b""]);
    Ok(())
}

#[test]
fn a_batch_touches_where_each_flow_lands() -> TestResult {
    let item = |id: &str, partition: Option<&str>| {
        let mut entries = vec![("id", text(id))];
        if let Some(partition) = partition {
            entries.push(("partition_key", text(partition)));
        }
        map(entries)
    };
    let batch = vec![
        ("type", text("jobs")),
        ("state", text("queued")),
        ("partition_key", text("p:1")),
        (
            "items",
            Term::List(vec![item("a", None), item("b", Some("q:1"))]),
        ),
    ];
    assert_eq!(keys("FLOW.CREATE_MANY", batch)?, ["p:1", "q:1"]);
    // A null names none, and a batch in no partition has none to give.
    let null = |id| map(vec![("id", text(id)), ("partition_key", Term::Nil)]);
    for (partition, key) in [(text("p:1"), "p:1"), (Term::Nil, "a")] {
        let batch = vec![
            ("type", text("jobs")),
            ("state", text("queued")),
            ("partition_key", partition),
            ("items", Term::List(vec![null("a")])),
        ];
        assert_eq!(keys("FLOW.CREATE_MANY", batch)?, [key]);
    }
    let request = CreateFlows {
        flow_type: b"jobs".to_vec(),
        state: b"queued".to_vec(),
        run_at_ms: None,
        priority: 0,
        flows: vec![
            NewFlow {
                id: b"a".to_vec(),
                partition: None,
                payload: None,
            },
            NewFlow {
                id: b"b".to_vec(),
                partition: Some(b"p:1".to_vec()),
                payload: None,
            },
        ],
    };
    assert_eq!(created(&request), [b"a".as_slice(), b"p:1"]);
    same_keys(
        visited(|emit| visit_created(&request, emit)),
        strings(&created(&request)),
    )?;
    let completion = CompleteFlow {
        id: b"a".to_vec(),
        partition: Some(b"p:2".to_vec()),
        lease_token: b"t".to_vec(),
        fence: 1,
        result: None,
    };
    let completions = [completion];
    assert_eq!(completed(&completions), [b"p:2".as_slice()]);
    same_keys(
        visited(|emit| visit_completed(&completions, emit)),
        strings(&completed(&completions)),
    )?;
    Ok(())
}

#[test]
fn a_claim_query_or_count_touches_the_partitions_it_names_or_every_one() -> TestResult {
    let claim_keys = |partition: Option<&str>| -> TestResult<Vec<Vec<u8>>> {
        let mut entries = vec![
            ("type", text("jobs")),
            ("worker", text("w")),
            ("lease_ms", Term::Int(1_000)),
            ("limit", Term::Int(1)),
        ];
        if let Some(partition) = partition {
            entries.push(("partition_key", text(partition)));
        }
        let parsed = claim::parse("FLOW.CLAIM_DUE", &map(entries))?;
        same_keys(
            visited(|emit| visit_claimed(&parsed.request, emit)),
            strings(&claimed(&parsed.request)),
        )?;
        Ok(claimed(&parsed.request)
            .into_iter()
            .map(<[u8]>::to_vec)
            .collect())
    };
    assert_eq!(claim_keys(Some("p:1"))?, [b"p:1".to_vec()]);
    assert_eq!(claim_keys(None)?, [b"*".to_vec()]);
    assert_eq!(claim_keys(Some("ANY"))?, [b"*".to_vec()]);
    let governed = vec![
        ("type", text("jobs")),
        ("worker", text("w")),
        ("partition_key", text("p:1")),
        ("governance_limit_scope", text("mails")),
        ("governance_shard_id", Term::Int(0)),
    ];
    let governed = claim::parse("FLOW.CLAIM_DUE", &map(governed))?.request;
    same_keys(
        visited(|emit| visit_claimed(&governed, emit)),
        vec!["p:1".to_owned(), "mails".to_owned()],
    )?;
    assert_eq!(claimed(&governed), [b"p:1".as_slice(), b"mails"]);
    let query = |params: Vec<(&str, Term)>| {
        let text_query = "FROM runs WHERE partition_key = @partition AND type = @type \
            AND state = @state ORDER BY updated_at_ms ASC LIMIT 10 RETURN RECORDS";
        // A point read by run id alone touches `*`, as a get without a
        // partition does (Elixir checks the id's auto bucket).
        let unpinned = "FROM runs WHERE run_id = 'a' RETURN RECORD";
        let pinned = params.iter().any(|(name, _)| *name == "partition");
        keys(
            "FLOW.QUERY",
            vec![
                ("version", text("FQL1")),
                ("query", text(if pinned { text_query } else { unpinned })),
                ("params", map(params)),
            ],
        )
    };
    assert_eq!(
        query(vec![
            ("partition", text("p:1")),
            ("type", text("jobs")),
            ("state", text("ready"))
        ])?,
        ["p:1"]
    );
    assert_eq!(query(Vec::new())?, ["*"]);
    assert_eq!(keys("FLOW.INFO", vec![("type", text("jobs"))])?, ["*"]);
    assert_eq!(
        keys(
            "FLOW.INFO",
            vec![("type", text("jobs")), ("partition_key", text("p:1"))]
        )?,
        ["p:1"]
    );
    Ok(())
}

#[test]
fn commands_read_or_write_their_keys_as_elixir_lists_them() {
    assert_eq!(access("FLOW.GET"), Access::Read);
    assert_eq!(access("FLOW.QUERY"), Access::Read);
    assert_eq!(access("FLOW.CREATE"), Access::Write);
    assert_eq!(access("FLOW.CLAIM_DUE"), Access::Write);
    assert_eq!(access("FLOW.QUERY.INDEXES"), Access::ReadWrite);
    // It hands out copies of what the Flow holds; Elixir lists it as a write.
    assert_eq!(access("FLOW.FORK"), Access::ReadWrite);
}

#[test]
fn the_acl_visits_what_each_command_lists() -> TestResult {
    let target = |entries: Vec<(&str, Term)>| {
        let mut all = vec![("type", text("scheduled"))];
        all.extend(entries);
        map(all)
    };
    let schedule = |id: &str, target: Term| {
        vec![
            ("id", text(id)),
            ("kind", text("one_shot")),
            ("delay_ms", Term::Int(1_000)),
            ("target", target),
        ]
    };
    let approval = |id: &str, flow_id: &str, scope: &str| {
        vec![
            ("id", text(id)),
            ("flow_id", text(flow_id)),
            ("scope", text(scope)),
        ]
    };
    for (name, entries, expected) in [
        ("FLOW.GET", vec![("id", text("f1"))], vec!["*"]),
        (
            "FLOW.GET",
            vec![("id", text("f1")), ("partition_key", text("GLOBAL"))],
            vec!["*"],
        ),
        (
            "FLOW.SCHEDULE.CREATE",
            schedule("q:s", target(Vec::new())),
            vec!["q:s", "*"],
        ),
        (
            "FLOW.SCHEDULE.CREATE",
            schedule("q:s", target(vec![("partition_key", text("p:t"))])),
            vec!["q:s", "p:t"],
        ),
        (
            "FLOW.SCHEDULE.CREATE",
            schedule("q:s", target(vec![("id", text("f9"))])),
            vec!["q:s", "f9"],
        ),
        (
            "FLOW.APPROVAL.REQUEST",
            approval("a1", "f1", "a1"),
            vec!["a1", "f1"],
        ),
        (
            "FLOW.APPROVAL.REQUEST",
            approval("a1", "f1", "p:1"),
            vec!["a1", "f1", "p:1"],
        ),
        ("FLOW.APPROVAL.GET", vec![("id", text("a1"))], vec!["*"]),
    ] {
        assert_eq!(keys(name, entries)?, expected, "{name}");
    }
    Ok(())
}

/// A schedule whose target names no partition is refused as such, even
/// when its id is outside the user's patterns too, as the listed check did.
#[test]
fn a_schedule_without_a_target_partition_is_refused_before_its_id() -> TestResult {
    let command = flow::parse(
        "FLOW.SCHEDULE.CREATE",
        &map(vec![
            ("id", text("q:s")),
            ("kind", text("one_shot")),
            ("delay_ms", Term::Int(1_000)),
            ("target", map(vec![("type", text("scheduled"))])),
        ]),
    )?;
    let rules = KeyRules::Patterns(std::sync::Arc::new(vec![KeyPattern::new(
        "p:*".to_owned(),
        Grant::ReadWrite,
    )]));
    let listed = rules.check("FLOW.SCHEDULE.CREATE", &flow_keys(&command));
    let streamed = rules.check_visit("FLOW.SCHEDULE.CREATE", &mut |emit| {
        visit_flow(&command, emit)
    });
    assert_eq!(
        streamed,
        Err(Refusal::NoPerm(
            "NOPERM generated schedule targets require an authorized partition_key for scoped users"
                .to_owned()
        ))
    );
    assert_eq!(streamed, listed);
    Ok(())
}
