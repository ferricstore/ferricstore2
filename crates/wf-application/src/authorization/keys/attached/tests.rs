use super::super::super::rights::Rights;
use super::super::super::{User, compiled::CompiledUser, parse_rule};
use super::*;
use crate::commands::flow;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn text(value: &str) -> Term {
    Term::Bin(value.as_bytes().to_vec())
}

fn options(entries: &[(&str, Term)]) -> Term {
    let named = |(name, value): &(&str, Term)| (name.as_bytes().to_vec(), value.clone());
    Term::Map(entries.iter().map(named).collect())
}

fn keys(command: &FlowCommand) -> TestResult<Vec<String>> {
    let mut keys = Vec::new();
    visit_attached(command, &mut |key| {
        keys.push(String::from_utf8_lossy(key).into_owned());
        Ok(())
    })
    .map_err(|refusal| format!("{refusal:?}"))?;
    Ok(keys)
}

/// The rights of a user limited to some keys.
fn limited() -> TestResult<Reader> {
    let mut user = User::new();
    let rules = ["on", "~acme:*", "+@flow"];
    let rules: Result<Vec<_>, _> = rules
        .map(|rule| parse_rule(rule.as_bytes()))
        .into_iter()
        .collect();
    user.apply(&rules?)?;
    let user = std::sync::Arc::new(CompiledUser::new(1, 1, user));
    let rights = Rights {
        own: &user,
        issuer: None,
    };
    Reader::of(rights).ok_or_else(|| "it reads everything".into())
}

/// One Flow, new or claimed, with `attached` or none.
fn flow_with(attached: Option<(&'static str, Term)>) -> Term {
    let mut flow = vec![("id", text("a")), ("partition_key", text("acme:1"))];
    flow.extend(attached);
    options(&flow)
}

/// Every command that attaches a value, as it does with `attached`.
fn commands(attached: &Option<(&'static str, Term)>) -> TestResult<Vec<FlowCommand>> {
    let item = flow_with(attached.clone());
    let mut commands = Vec::new();
    let mut add = |name: &str, shared: &[(&'static str, Term)], list: Option<&'static str>| {
        let mut entries = match (list, &item) {
            (None, Term::Map(entries)) => entries.clone(),
            _ => Vec::new(),
        };
        let shared = shared.iter().cloned();
        let list = list.map(|list| (list, Term::List(vec![item.clone()])));
        let more = shared.chain(list);
        entries.extend(more.map(|(name, value)| (name.as_bytes().to_vec(), value)));
        flow::parse(name, &Term::Map(entries)).map(|command| commands.push(command))
    };
    let new = [("type", text("t")), ("state", text("queued"))];
    let lease = [
        ("lease_token", text("w:1:1")),
        ("fencing_token", Term::Int(1)),
    ];
    let step = [("from_state", text("a")), ("to_state", text("b"))];
    add("FLOW.CREATE", &new, None)?;
    add("FLOW.CREATE_MANY", &new, Some("items"))?;
    let start = [
        ("type", text("t")),
        ("initial_state", text("a")),
        ("worker", text("w")),
    ];
    add("FLOW.START_AND_CLAIM", &start, None)?;
    add(
        "FLOW.TRANSITION",
        &[step.clone(), lease.clone()].concat(),
        None,
    )?;
    add(
        "FLOW.TRANSITION_MANY",
        &[step, lease.clone()].concat(),
        Some("items"),
    )?;
    let group = [
        ("id", text("parent")),
        ("partition_key", text("acme:1")),
        ("type", text("t")),
        ("group_id", text("g")),
        ("wait_state", text("w")),
        ("success", text("s")),
        ("failure", text("f")),
    ];
    add(
        "FLOW.SPAWN_CHILDREN",
        &[group.to_vec(), lease.to_vec()].concat(),
        Some("children"),
    )?;
    if attached
        .as_ref()
        .is_none_or(|(name, _)| *name == "value_refs")
    {
        add("FLOW.SIGNAL", &[("signal", text("s"))], None)?;
    }
    Ok(commands)
}

/// The shard asks about what a limited caller attaches. Without the caller's
/// rights it cannot, and every key must be the caller's.
#[test]
fn a_value_is_attached_with_the_caller_s_rights_or_every_key() -> TestResult {
    let reader = limited()?;
    let reference = || text("f:{f:AAAAAAAAAAAAAAAAAAAAAA}:v:p:f1:1");
    for attached in [
        ("payload_ref", reference()),
        ("value_refs", options(&[("doc", reference())])),
    ] {
        for mut command in commands(&Some(attached.clone()))? {
            assert_eq!(keys(&command)?, ["*"], "{command:?}");
            lend(&mut command, || Some(reader.clone()));
            assert_eq!(keys(&command)?.len(), 0, "{command:?}");
        }
    }
    for mut command in commands(&None)? {
        assert_eq!(keys(&command)?.len(), 0, "{command:?}");
        lend(&mut command, || Some(reader.clone()));
        assert!(
            !format!("{command:?}").contains("Some(Reader"),
            "{command:?}"
        );
    }
    Ok(())
}

/// The Flows of a schedule are made later, with nobody's rights. A value of
/// their own partition adds no key, one of a Flow without a partition that
/// Flow's id, and any other every key.
#[test]
fn a_schedule_tells_the_key_of_what_its_flows_attach() -> TestResult {
    let tag = |name: &[u8]| Partition::Named(name.to_vec()).tag();
    let own = format!("f:{{{}}}:v:p:f1:1", tag(b"acme:1"));
    let other = format!("f:{{{}}}:v:p:f1:1", tag(b"beta:1"));
    for (reference, partition, expected) in [
        (own.as_str(), Some("acme:1"), vec![]),
        (own.as_str(), None, vec!["*"]),
        (other.as_str(), Some("acme:1"), vec!["*"]),
        ("f:{fa:7}:v:p:beta-1:1", Some("acme:1"), vec!["beta-1"]),
        ("f:{fa:7}:v:n:YmV0YS0x:bmFtZQ:1", None, vec!["beta-1"]),
        ("f:{fa:7}:v:s:c2hhcmVk:1", None, vec!["*"]),
        ("no reference", None, vec![]),
    ] {
        for attached in [
            ("payload_ref", text(reference)),
            ("value_refs", options(&[("doc", text(reference))])),
        ] {
            let mut target = vec![("id", text("new")), ("type", text("t")), attached];
            target.extend(partition.map(|name| ("partition_key", text(name))));
            let schedule = options(&[
                ("id", text("acme:s")),
                ("kind", text("one_shot")),
                ("at_ms", Term::Int(1)),
                ("target", options(&target)),
            ]);
            let command = flow::parse("FLOW.SCHEDULE.CREATE", &schedule)?;
            assert_eq!(keys(&command)?, expected, "{reference} from {partition:?}");
        }
    }
    Ok(())
}
