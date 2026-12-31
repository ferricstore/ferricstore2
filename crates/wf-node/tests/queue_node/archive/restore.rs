//! `FLOW.ARCHIVE.RESTORE`: a Flow of a pack is a finished one of the node
//! again, with its values, until its retention ends once more.

mod refused;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use wf_application::commands::flow::Term;
use wf_application::commands::queue::{QueueService, ServiceError};
use wf_consensus::group::NEWEST;
use wf_node::composition::{ArchiveConfig, QueueNode};

use super::super::call;
use super::super::replica::{MEMBERS, open_with, peers, serving};
use super::aside::has;
use super::packs::{until_on_disk, until_packed};
use super::read::{archived, fields, pack, packed};
use super::status::{count, status, until};
use super::{
    Answer, Store, TestResult, archive, archiving, at_once, directory, field, finish, finish_in,
    map, policy, run, text,
};

/// What differs of a Flow that came back: it goes at another time.
const GOES: &str = "terminal_retention_until_ms";

/// Asks for Flow `id` of partition `p` back.
fn restore(node: &QueueNode, id: &str, more: &[(&str, Term)]) -> TestResult<Answer> {
    let mut asked = vec![("id", text(id)), ("partition_key", text("p"))];
    asked.extend_from_slice(more);
    run(node, "FLOW.ARCHIVE.RESTORE", &asked)
}

/// The fields of a Flow, and its history.
type Whole = (Vec<(Vec<u8>, Term)>, Term);

/// All that `node` tells of Flow `id` of partition `p` but when it goes, and
/// its history.
fn whole(node: &QueueNode, id: &str) -> TestResult<Whole> {
    let of = [("id", text(id)), ("partition_key", text("p"))];
    let mut all = of.to_vec();
    all.extend([("payload", Term::Bool(true)), ("values", Term::Bool(true))]);
    let flow = run(node, "FLOW.GET", &all)??;
    Ok((fields(&flow, &[GOES])?, run(node, "FLOW.HISTORY", &of)??))
}

/// How many Flows of type `t` the archive lists.
fn listed(node: &QueueNode) -> TestResult<usize> {
    match field(
        &run(node, "FLOW.ARCHIVE.LIST", &[("type", text("t"))])??,
        "flows",
    ) {
        Term::List(flows) => Ok(flows.len()),
        other => Err(format!("{other:?}").into()),
    }
}

/// Waits until `node` has Flow `id` no more.
fn until_gone(node: &QueueNode, id: &str) -> TestResult {
    until(node, |told| {
        Ok(count(told, "audit", "waiting")? == 0 && !has(node, id)?)
    })?;
    Ok(())
}

/// The other Flow, whose value it refers to, is in the same pack and gone too.
#[test]
fn a_flow_comes_back_as_it_was() -> TestResult {
    let path = directory("archive-restore")?;
    let store = Arc::new(Store::default());
    let node = archiving(&path, &store)?;
    policy(&node, "t", text("audit"))?;
    let put = [
        ("value", map(&[("city", text("Haifa"))])),
        ("partition_key", text("p")),
        // Long enough to be there when the Flow goes, also on a busy machine.
        ("ttl_ms", Term::Int(5_000)),
    ];
    let shared = field(&run(&node, "FLOW.VALUE.PUT", &put)??, "ref");
    let own = [
        ("values", map(&[("map", text("streets"))])),
        ("retention_ttl_ms", Term::Int(1)),
    ];
    finish_in(&node, "t", ("p", "other"), &own)?;
    let of = [("id", text("other")), ("partition_key", text("p"))];
    let owned = field(&field(&run(&node, "FLOW.GET", &of)??, "value_refs"), "map");
    let owned = match field(&owned, "ref") {
        Term::Nil => owned,
        reference => reference,
    };
    let more = [
        (
            "value_refs",
            map(&[("address", shared.clone()), ("map", owned)]),
        ),
        ("attributes", map(&[("vip", text("yes"))])),
        ("retention_ttl_ms", Term::Int(1)),
    ];
    finish_in(&node, "t", ("p", "a"), &more)?;
    until_on_disk(&node, 2)?;
    let before = whole(&node, "a")?;
    drop(node);

    let node = at_once(&path, &store)?;
    until_packed(&node, "audit", 2)?;
    let in_pack = pack(&archived(&node, "a", &[])?);
    // The shared value goes by its own time.
    let kept = |node: &QueueNode| -> TestResult<bool> {
        let read = [("refs", Term::List(vec![shared.clone()]))];
        let values = run(node, "FLOW.VALUE.MGET", &read)??;
        Ok(format!("{values:?}").contains("Haifa"))
    };
    until(&node, |_| Ok(!kept(&node)?))?;

    let told = restore(&node, "a", &[("retention_ttl_ms", Term::Int(3_600_000))])??;
    assert_eq!(whole(&node, "a")?, before);
    let stands = run(
        &node,
        "FLOW.GET",
        &[("id", text("a")), ("partition_key", text("p"))],
    )??;
    assert_eq!(fields(&told, &["archive"])?, fields(&stands, &[])?);
    let expected = map(&[
        ("class", text("audit")),
        ("pack", in_pack),
        ("unreadable", Term::List(Vec::new())),
    ]);
    assert_eq!(field(&told, "archive"), expected);
    // It is in its pack all the same, and only there once.
    assert_eq!(listed(&node)?, 2);
    assert_eq!(field(&archived(&node, "a", &[])?, "id"), text("a"));
    node.snapshot()?;
    drop(node);
    let node = at_once(&path, &store)?;
    assert_eq!(whole(&node, "a")?, before);
    Ok(())
}

/// Its id says where it is, there as here.
#[test]
fn one_without_a_partition_comes_back_where_it_was() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-restore-auto")?;
    let node = archiving(&path, &store)?;
    policy(&node, "t", text("audit"))?;
    let of = [("id", text("a"))];
    let create = [
        ("id", text("a")),
        ("type", text("t")),
        ("state", text("work")),
        ("payload", text("what it is about")),
    ];
    run(&node, "FLOW.CREATE", &create)??;
    let cancel = [
        ("id", text("a")),
        ("fencing_token", Term::Int(0)),
        ("ttl_ms", Term::Int(1)),
    ];
    run(&node, "FLOW.CANCEL", &cancel)??;
    until_on_disk(&node, 1)?;
    let before = fields(&run(&node, "FLOW.GET", &of)??, &[GOES])?;
    drop(node);
    let node = at_once(&path, &store)?;
    until_packed(&node, "audit", 1)?;
    assert_eq!(run(&node, "FLOW.GET", &of)?, Ok(Term::Nil));
    let back = [
        ("id", text("a")),
        ("retention_ttl_ms", Term::Int(3_600_000)),
    ];
    run(&node, "FLOW.ARCHIVE.RESTORE", &back)??;
    assert_eq!(fields(&run(&node, "FLOW.GET", &of)??, &[GOES])?, before);
    Ok(())
}

/// Its pack has it: another would tell it twice, and an old one as the last.
#[test]
fn one_that_did_not_change_goes_without_a_second_pack() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-restore-again")?;
    let node = packed(&path, &store, &["a"])?;
    let first = archived(&node, "a", &[])?;
    let objects = store.names();
    for _ in 0..2 {
        restore(&node, "a", &[("retention_ttl_ms", Term::Int(50))])??;
        until_gone(&node, "a")?;
        assert_eq!(archived(&node, "a", &[])?, first);
    }
    assert_eq!((store.names(), listed(&node)?), (objects, 1));

    // One that something was done to is another, and the last one.
    restore(&node, "a", &[("retention_ttl_ms", Term::Int(3_000))])??;
    let signal = [
        ("id", text("a")),
        ("partition_key", text("p")),
        ("signal", text("seen")),
    ];
    run(&node, "FLOW.SIGNAL", &signal)??;
    until_packed(&node, "audit", 2)?;
    let last = archived(&node, "a", &[])?;
    assert_ne!(pack(&last), pack(&first));
    assert_ne!(field(&last, "version"), field(&first, "version"));
    assert_eq!(listed(&node)?, 2);
    Ok(())
}

/// Its new class has no pack with it.
#[test]
fn one_whose_type_has_another_class_now_goes_there() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-restore-class")?;
    let node = packed(&path, &store, &["a"])?;
    policy(&node, "t", text("cold"))?;
    restore(&node, "a", &[("retention_ttl_ms", Term::Int(1))])??;
    until_packed(&node, "cold", 1)?;
    let class = field(&field(&archived(&node, "a", &[])?, "archive"), "class");
    assert_eq!(class, text("cold"));
    assert_eq!(count(&status(&node)?, "audit", "flows")?, 1);
    Ok(())
}

/// It runs again as any Flow that is rewound, and is archived anew.
#[test]
fn one_that_came_back_is_rewound() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-restore-rewind")?;
    let node = at_once(&path, &store)?;
    policy(&node, "t", text("audit"))?;
    let of = [("id", text("a")), ("partition_key", text("p"))];
    let mut create = of.to_vec();
    create.extend([("type", text("t")), ("state", text("work"))]);
    run(&node, "FLOW.CREATE", &create)??;
    let mut cancel = of.to_vec();
    cancel.extend([("fencing_token", Term::Int(0)), ("ttl_ms", Term::Int(1))]);
    run(&node, "FLOW.CANCEL", &cancel)??;
    until_packed(&node, "audit", 1)?;
    restore(&node, "a", &[("retention_ttl_ms", Term::Int(3_600_000))])??;
    let Term::List(history) = run(&node, "FLOW.HISTORY", &of)?? else {
        return Err("no history".into());
    };
    let Some(Term::List(first)) = history.first() else {
        return Err(format!("{history:?}").into());
    };
    let mut rewind = of.to_vec();
    rewind.push(("to_event", first.first().cloned().ok_or("no event")?));
    run(&node, "FLOW.REWIND", &rewind)??;
    assert_eq!(field(&run(&node, "FLOW.GET", &of)??, "state"), text("work"));
    let cancel = [
        ("id", text("a")),
        ("partition_key", text("p")),
        (
            "fencing_token",
            field(&run(&node, "FLOW.GET", &of)??, "fencing_token"),
        ),
        ("ttl_ms", Term::Int(1)),
    ];
    run(&node, "FLOW.CANCEL", &cancel)??;
    until_packed(&node, "audit", 2)?;
    assert_eq!(
        field(&archived(&node, "a", &[])?, "state"),
        text("cancelled")
    );
    Ok(())
}

/// Its parent heard of its end when it ended.
#[test]
fn a_child_that_comes_back_tells_its_parent_nothing() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-restore-child")?;
    let node = at_once(&path, &store)?;
    policy(&node, "t", text("audit"))?;
    let of = |id: &str| [("id", text(id)), ("partition_key", text("p"))];
    let mut parent = of("parent").to_vec();
    parent.extend([("type", text("other")), ("state", text("dispatch"))]);
    run(&node, "FLOW.CREATE", &parent)??;
    let children = ["a", "b"].map(|id| map(&[("id", text(id)), ("type", text("t"))]));
    let mut spawn = of("parent").to_vec();
    spawn.extend([
        ("from_state", text("dispatch")),
        ("fencing_token", Term::Int(0)),
        ("children", Term::List(children.to_vec())),
        ("group_id", text("g")),
        ("wait", text("all")),
        ("wait_state", text("waiting")),
        ("success", text("done")),
        ("failure", text("broken")),
    ]);
    run(&node, "FLOW.SPAWN_CHILDREN", &spawn)??;
    let mut cancel = of("a").to_vec();
    cancel.extend([("fencing_token", Term::Int(0)), ("ttl_ms", Term::Int(1))]);
    run(&node, "FLOW.CANCEL", &cancel)??;
    until_packed(&node, "audit", 1)?;
    let before = whole(&node, "parent")?;
    restore(&node, "a", &[])??;
    assert_eq!(whole(&node, "parent")?, before);
    Ok(())
}

#[test]
fn every_member_has_what_came_back() -> TestResult {
    let path = directory("archive-restore-group")?;
    let peers = peers()?;
    let store = Arc::new(Store::default());
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        let mut node = open_with(&path, id, &peers, (0, true))?;
        node.archive_to(ArchiveConfig {
            max_wait: Duration::from_millis(1),
            ..archive(&Arc::new(store.client()))
        })?;
        nodes.insert(id, node);
    }
    let led = serving(&nodes, "probe-1")?;
    let leader = nodes.get(&led).ok_or("no leader")?;
    let raised = call(|reply| leader.finalize_upgrade(reply))?;
    assert_eq!(raised, Ok(Ok(NEWEST)));
    policy(leader, "t", text("audit"))?;
    finish(leader, "t", "a", 1)?;
    until_packed(leader, "audit", 1)?;
    for (_, node) in nodes.iter().filter(|(id, _)| **id != led) {
        assert_eq!(restore(node, "a", &[])?, Err(ServiceError::Reroute));
    }
    let stays = [("retention_ttl_ms", Term::Int(3_600_000))];
    restore(leader, "a", &stays)??;
    let expected = whole(leader, "a")?;
    for (id, node) in &nodes {
        assert_eq!(whole(node, "a")?, expected, "member {id}");
    }
    Ok(())
}
