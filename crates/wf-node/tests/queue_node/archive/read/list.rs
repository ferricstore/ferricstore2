//! `FLOW.ARCHIVE.LIST`: which Flows, in what order, and in parts.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use wf_application::commands::flow::Term;
use wf_node::composition::QueueNode;

use super::{
    Store, TestResult, archiving, at_once, directory, field, finish_in, policy, run, text,
    until_on_disk, until_packed,
};

/// The ids an answer has, in its order.
pub(in super::super) fn ids(list: &Term) -> TestResult<Vec<String>> {
    let Term::List(flows) = field(list, "flows") else {
        return Err(format!("no list: {list:?}").into());
    };
    let ids = flows.iter().map(|flow| match field(flow, "id") {
        Term::Bin(id) => Ok(String::from_utf8(id)?),
        other => Err(format!("{other:?}").into()),
    });
    ids.collect()
}

pub(in super::super) fn list(node: &QueueNode, more: &[(&str, Term)]) -> TestResult<Term> {
    let mut options = vec![("type", text("t"))];
    options.extend_from_slice(more);
    options.dedup_by(|later, first| {
        let same = later.0 == first.0;
        if same {
            first.1 = later.1.clone();
        }
        same
    });
    Ok(run(node, "FLOW.ARCHIVE.LIST", &options)??)
}

fn cancelled(node: &QueueNode, id: &str) -> TestResult {
    let of = [("id", text(id)), ("partition_key", text("p"))];
    let mut create = of.to_vec();
    create.extend([
        ("type", text("t")),
        ("state", text("work")),
        ("retention_ttl_ms", Term::Int(1)),
    ]);
    run(node, "FLOW.CREATE", &create)??;
    let mut cancel = of.to_vec();
    cancel.push(("fencing_token", Term::Int(0)));
    run(node, "FLOW.CANCEL", &cancel)??;
    Ok(())
}

/// Three packs: `a`, `b` and one of another type in the first; `c`, `d` of
/// partition `q` and `e`, which was cancelled, in the second; `f` in the third.
/// None waits for the next.
pub(in super::super) fn three(name: &str, store: &Arc<Store>) -> TestResult<(PathBuf, QueueNode)> {
    let path = directory(name)?;
    let retention = [("retention_ttl_ms", Term::Int(1))];
    let mut before = 0;
    for part in [
        &[("p", "a"), ("p", "b"), ("p", "of-u")][..],
        &[("p", "c"), ("q", "d"), ("p", "e")],
        &[("p", "f")],
    ] {
        let node = archiving(&path, store)?;
        for flow_type in ["t", "u"] {
            policy(&node, flow_type, text("audit"))?;
        }
        for (partition, id) in part {
            // Each ends at a time of its own.
            std::thread::sleep(Duration::from_millis(2));
            match *id {
                "e" => cancelled(&node, id)?,
                "of-u" => finish_in(&node, "u", (partition, id), &retention)?,
                _ => finish_in(&node, "t", (partition, id), &retention)?,
            }
        }
        let count = i64::try_from(part.len())?;
        until_on_disk(&node, count)?;
        drop(node);
        let node = at_once(&path, store)?;
        before += count;
        until_packed(&node, "audit", before)?;
    }
    let node = at_once(&path, store)?;
    Ok((path, node))
}

#[test]
fn a_list_has_the_last_pack_first_and_in_each_the_last_flow() -> TestResult {
    let store = Arc::new(Store::default());
    let (_, node) = three("archive-list", &store)?;
    let whole = list(&node, &[])?;
    assert_eq!(ids(&whole)?, ["f", "e", "d", "c", "b", "a"]);
    assert_eq!(field(&whole, "cursor"), Term::Nil);
    assert_eq!(field(&whole, "unreadable"), Term::List(Vec::new()));
    let Term::List(flows) = field(&whole, "flows") else {
        return Err("no list".into());
    };
    let d = flows.get(2).ok_or("no third")?;
    let get = [("id", text("d")), ("partition_key", text("q"))];
    let told = run(&node, "FLOW.ARCHIVE.GET", &get)??;
    for (of_list, of_flow) in [
        ("id", "id"),
        ("partition_key", "partition_key"),
        ("type", "type"),
        ("state", "state"),
        ("created_at_ms", "created_at_ms"),
        ("finished_at_ms", "updated_at_ms"),
        ("version", "version"),
    ] {
        let listed = field(d, of_list);
        assert_ne!(listed, Term::Nil, "{of_list}");
        assert_eq!(listed, field(&told, of_flow), "{of_list}");
    }
    let archive = field(&told, "archive");
    for what in ["class", "pack"] {
        assert_eq!(field(d, what), field(&archive, what), "{what}");
    }
    Ok(())
}

#[test]
fn a_list_is_of_a_partition_a_state_and_a_time() -> TestResult {
    let store = Arc::new(Store::default());
    let (_, node) = three("archive-list-of", &store)?;
    let of = |more: &[(&str, Term)]| ids(&list(&node, more)?);
    assert_eq!(of(&[("partition_key", text("q"))])?, ["d"]);
    assert_eq!(of(&[("state", text("cancelled"))])?, ["e"]);
    assert_eq!(of(&[("state", text("failed"))])?, Vec::<String>::new());
    assert_eq!(of(&[("type", text("none"))])?, Vec::<String>::new());
    assert_eq!(of(&[("type", text("u"))])?, ["of-u"]);
    let whole = list(&node, &[])?;
    let Term::List(flows) = field(&whole, "flows") else {
        return Err("no list".into());
    };
    let at = |place: usize| flows.get(place).map(|flow| field(flow, "finished_at_ms"));
    let (d, b) = (at(2).ok_or("no d")?, at(4).ok_or("no b")?);
    let between = [("from_ms", b.clone()), ("to_ms", d)];
    assert_eq!(of(&between)?, ["d", "c", "b"]);
    assert_eq!(of(&[("to_ms", b)])?, ["b", "a"]);
    Ok(())
}

/// A cursor goes on where the last answer ended, whatever came since.
#[test]
fn a_list_comes_in_parts() -> TestResult {
    let store = Arc::new(Store::default());
    let (_, node) = three("archive-list-parts", &store)?;
    for limit in 1..=7 {
        let (mut all, mut cursor) = (Vec::new(), Term::Nil);
        loop {
            let more = [("limit", Term::Int(limit)), ("cursor", cursor)];
            let part = list(&node, &more)?;
            let ids = ids(&part)?;
            assert!(ids.len() <= usize::try_from(limit)?);
            all.extend(ids);
            cursor = field(&part, "cursor");
            if cursor == Term::Nil {
                break;
            }
            assert!(all.len() < 7, "{all:?}");
        }
        assert_eq!(all, ["f", "e", "d", "c", "b", "a"], "{limit}");
    }
    let first = list(&node, &[("limit", Term::Int(2))])?;
    assert_eq!(ids(&first)?, ["f", "e"]);
    let retention = [("retention_ttl_ms", Term::Int(1))];
    finish_in(&node, "t", ("p", "g"), &retention)?;
    until_packed(&node, "audit", 8)?;
    let next = [("cursor", field(&first, "cursor"))];
    assert_eq!(ids(&list(&node, &next)?)?, ["d", "c", "b", "a"]);
    Ok(())
}
