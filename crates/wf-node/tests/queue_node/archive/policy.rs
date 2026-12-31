//! The policy key `archive`: the class in which a type's finished Flows are
//! kept once their retention ends.

use std::collections::BTreeMap;
use std::sync::Arc;

use wf_application::commands::flow::text::{self as command, Parsed};
use wf_application::commands::flow::{self, Term};
use wf_application::commands::queue::QueueService;
use wf_consensus::group::NEWEST;
use wf_node::composition::QueueNode;

use super::super::replica::{MEMBERS, open_with, peers, serving};
use super::super::{call, flow_release};
use super::{
    Answer, Store, TestResult, archive, archiving, directory, field, map, open, run, says, text,
};

/// Sets type `t`'s class to `class`.
fn set(node: &QueueNode, class: Term) -> TestResult<Answer> {
    let entries = [("type", text("t")), ("archive", class)];
    run(node, "FLOW.POLICY.SET", &entries)
}

/// The class the policy of `flow_type` names, if it says one.
fn class(node: &QueueNode, flow_type: &str) -> TestResult<Option<Term>> {
    let policy = run(node, "FLOW.POLICY.GET", &[("type", text(flow_type))])??;
    Ok(policy.get(b"archive").cloned())
}

#[test]
fn a_class_is_the_type_s_and_shows_only_when_set() -> TestResult {
    let path = directory("archive-policy")?;
    let store = Arc::new(Store::default());
    let node = archiving(&path, &store)?;
    assert_eq!(class(&node, "t")?, None);
    let told = set(&node, text("audit"))??;
    assert_eq!(field(&told, "archive"), text("audit"));
    // Another set keeps it, and so does a start, with an archive or without.
    let other = [("type", text("t")), ("max_active_ms", Term::Int(60_000))];
    run(&node, "FLOW.POLICY.SET", &other)??;
    assert_eq!(class(&node, "t")?, Some(text("audit")));
    drop(node);
    let node = open(&path, 2)?;
    assert_eq!(class(&node, "t")?, Some(text("audit")));
    drop(node);
    let node = archiving(&path, &store)?;
    set(&node, text("cold"))??;
    assert_eq!(class(&node, "t")?, Some(text("cold")));
    set(&node, Term::Nil)??;
    assert_eq!(class(&node, "t")?, None);
    Ok(())
}

#[test]
fn a_class_is_one_the_node_has() -> TestResult {
    let path = directory("archive-classes")?;
    let node = archiving(&path, &Arc::new(Store::default()))?;
    let form = "ERR flow archive must be the name of a class: 1 to 32 of a-z, 0-9 and -";
    for (wrong, why) in [
        (
            text("legal"),
            "ERR this node has no archive class 'legal'; it has: audit, cold",
        ),
        (text(""), form),
        (text("Audit"), form),
        (text("a/b"), form),
        (text("none"), form),
        (text(&"a".repeat(33)), form),
        (Term::Int(1), form),
        (Term::List(Vec::new()), form),
    ] {
        assert_eq!(says(set(&node, wrong.clone())?), why, "{wrong:?}");
    }
    let state = map(&[("work", map(&[("archive", text("audit"))]))]);
    let entries = [("type", text("t")), ("states", state)];
    assert_eq!(
        says(run(&node, "FLOW.POLICY.SET", &entries)?),
        "ERR flow archive is type-level only"
    );
    // The first one said is taken without a policy, and the last one with it.
    for policy in [None, Some(text("cold"))] {
        for (one, other) in [("audit", "legal"), ("legal", "audit")] {
            let twice = [
                ("type", text("t")),
                ("archive", text(one)),
                ("archive", text(other)),
            ];
            assert_eq!(
                says(run(&node, "FLOW.POLICY.SET", &twice)?),
                "ERR this node has no archive class 'legal'; it has: audit, cold"
            );
        }
        assert_eq!(class(&node, "t")?, policy);
        set(&node, text("cold"))??;
    }
    drop(node);

    let node = open(&path, 2)?;
    assert_eq!(
        says(set(&node, text("audit"))?),
        "ERR this node has no archive: FERRICSTORE_ARCHIVE_URL and FERRICSTORE_ARCHIVE_CLASSES set one"
    );
    assert_eq!(class(&node, "t")?, Some(text("cold")));
    // Taking a class away needs none.
    set(&node, Term::Nil)??;
    Ok(())
}

#[test]
fn a_class_as_text() -> TestResult {
    let words = |line: &str| line.split(' ').map(text).collect::<Vec<_>>();
    for (line, class) in [
        ("t ARCHIVE audit", text("audit")),
        ("t archive NONE", Term::Nil),
        ("t ARCHIVE none", Term::Nil),
    ] {
        let typed = map(&[("type", text("t")), ("archive", class)]);
        assert_eq!(
            command::parse(b"FLOW.POLICY.SET", &words(line))?,
            Parsed::Command(flow::parse("FLOW.POLICY.SET", &typed)?),
            "{line}"
        );
    }
    let state = command::parse(b"FLOW.POLICY.SET", &words("t STATE work ARCHIVE audit"));
    assert_eq!(
        state.map_err(|error| error.to_string()),
        Err("ERR flow archive is type-level only".to_owned())
    );
    Ok(())
}

/// A fork's runs are a test of a Flow that is kept already.
#[test]
fn a_fork_s_arm_has_the_policy_without_the_class() -> TestResult {
    let path = directory("archive-fork")?;
    let node = archiving(&path, &Arc::new(Store::default()))?;
    let entries = [
        ("type", text("t")),
        ("archive", text("audit")),
        ("max_active_ms", Term::Int(60_000)),
    ];
    run(&node, "FLOW.POLICY.SET", &entries)??;
    let named = [("id", text("a")), ("partition_key", text("p"))];
    let mut create = named.to_vec();
    create.extend([
        ("type", text("t")),
        ("state", text("work")),
        ("now_ms", Term::Int(1_000)),
    ]);
    run(&node, "FLOW.CREATE", &create)??;
    let mut fork = named.to_vec();
    fork.extend([
        ("to_event", text("1000-1")),
        ("group", text("g")),
        ("arm", text("one")),
    ]);
    let arm = field(&run(&node, "FLOW.FORK", &fork)??, "type");
    let policy = run(&node, "FLOW.POLICY.GET", &[("type", arm.clone())])??;
    assert_eq!(field(&policy, "max_active_ms"), Term::Int(60_000));
    assert_eq!(policy.get(b"archive"), None);
    // A second fork finds the arm's policy as it should be.
    let generation = field(&policy, "generation");
    fork.push(("count", Term::Int(2)));
    run(&node, "FLOW.FORK", &fork)??;
    let policy = run(&node, "FLOW.POLICY.GET", &[("type", arm)])??;
    assert_eq!(field(&policy, "generation"), generation);
    Ok(())
}

#[test]
fn a_group_takes_a_class_once_every_member_reads_it() -> TestResult {
    let path = directory("archive-level")?;
    let peers = peers()?;
    let store = Arc::new(Store::default());
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        let mut node = open_with(&path, id, &peers, (0, true))?;
        node.archive_to(archive(&store))?;
        nodes.insert(id, node);
    }
    let leader = serving(&nodes, "probe-1")?;
    let node = nodes.get(&leader).ok_or("no leader")?;
    assert_eq!(
        says(set(node, text("audit"))?),
        "ERR archive needs format level 5 and this group writes level 1; once every member runs \
         this release, send CLUSTER.UPGRADE FINALIZE"
    );
    set(node, Term::Nil)??;
    assert_eq!(call(|reply| node.finalize_upgrade(reply))?, Ok(Ok(NEWEST)));
    set(node, text("audit"))??;

    // The member that leads next has it from its log.
    drop(nodes.remove(&leader));
    let next = serving(&nodes, "probe-2")?;
    let node = nodes.get(&next).ok_or("no next leader")?;
    assert_eq!(class(node, "t")?, Some(text("audit")));
    let limited = flow_release::limit(node, Term::Int(3))??;
    assert_eq!(field(&limited, "archive"), text("audit"));
    Ok(())
}
