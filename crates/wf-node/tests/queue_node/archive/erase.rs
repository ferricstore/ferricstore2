//! `FLOW.ARCHIVE.ERASE`: a Flow is out of every pack and out of the bucket, and
//! every other Flow is as it was.

mod left;
mod meanwhile;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use wf_application::commands::flow::Term;
use wf_node::composition::QueueNode;

use super::aside::has;
use super::packs::{until_on_disk, until_packed};
use super::read::list::{ids, list, three};
use super::read::{archived, fields, pack, packed};
use super::restore::{restore, until_gone};
use super::status::{count, status, until};
use super::{
    Answer, Store, TestResult, archiving, at_once, directory, field, finish, map, policy, run,
    says, text,
};

/// Erases Flow `id` of partition `p`.
fn erase(node: &QueueNode, id: &str, more: &[(&str, Term)]) -> TestResult<Answer> {
    let mut asked = vec![("id", text(id)), ("partition_key", text("p"))];
    asked.extend_from_slice(more);
    run(node, "FLOW.ARCHIVE.ERASE", &asked)
}

/// Packs Flow `id` alone, which is in no other pack: one that goes to disk while
/// it is packed is in two. `flows` are in packs then.
fn pack_one(path: &Path, store: &Arc<Store>, id: &str, flows: i64) -> TestResult<QueueNode> {
    let node = archiving(path, store)?;
    policy(&node, "t", text("audit"))?;
    // Each ends at a time of its own.
    std::thread::sleep(Duration::from_millis(2));
    finish(&node, "t", id, 1)?;
    until_on_disk(&node, 1)?;
    drop(node);
    let node = at_once(path, store)?;
    until_packed(&node, "audit", flows)?;
    Ok(node)
}

/// The answer that so many Flows were in so many packs and what the node has.
fn erased(flows: i64, packs: i64, on_node: Term) -> Term {
    map(&[
        ("flows", Term::Int(flows)),
        ("node", on_node),
        ("packs", Term::Int(packs)),
    ])
}

type Fields = Vec<(Vec<u8>, Term)>;

/// What the archive has of the Flows of [`three`] but `without`.
fn others(node: &QueueNode, without: &str) -> TestResult<Vec<Fields>> {
    let all = [
        ("p", "a"),
        ("p", "b"),
        ("p", "of-u"),
        ("p", "c"),
        ("q", "d"),
        ("p", "e"),
        ("p", "f"),
    ];
    let all = all.into_iter().filter(|(_, id)| *id != without);
    let told = all.map(|(partition, id)| {
        let get = [
            ("id", text(id)),
            ("partition_key", text(partition)),
            ("history", Term::Int(9)),
        ];
        let told = run(node, "FLOW.ARCHIVE.GET", &get)??;
        // Where it is has another name now.
        fields(&told, &["archive"])
    });
    told.collect()
}

#[test]
fn a_flow_is_out_of_its_pack_and_every_other_is_as_it_was() -> TestResult {
    let store = Arc::new(Store::default());
    let (path, node) = three("archive-erase", &store)?;
    let before = others(&node, "c")?;
    let objects = store.names();
    assert_eq!(erase(&node, "c", &[])??, erased(1, 1, Term::Nil));
    let mut node = node;
    for again in [false, true] {
        if again {
            drop(node);
            node = at_once(&path, &store)?;
        }
        assert_eq!(archived(&node, "c", &[])?, Term::Nil);
        assert_eq!(others(&node, "c")?, before);
        assert_eq!(ids(&list(&node, &[])?)?, ["f", "e", "d", "b", "a"]);
        let told = status(&node)?;
        let of = |what: &str| count(&told, "audit", what);
        assert_eq!((of("packs")?, of("flows")?, of("begun")?), (3, 6, 0));
    }
    // The pack is two other objects, and the old ones are not there any more.
    let names = store.names();
    let new: Vec<_> = names
        .iter()
        .filter(|name| !objects.contains(name))
        .collect();
    assert_eq!((names.len(), new.len()), (6, 2));
    let sizes = names.iter().map(|name| store.object(name).len());
    let bytes = i64::try_from(sizes.sum::<usize>())?;
    assert_eq!(count(&status(&node)?, "audit", "bytes")?, bytes);
    // It is not there any more, and that is no fault.
    assert_eq!(erase(&node, "c", &[])??, erased(0, 0, Term::Nil));
    assert_eq!(erase(&node, "none", &[])??, erased(0, 0, Term::Nil));
    assert_eq!(store.names(), names);
    Ok(())
}

#[test]
fn a_pack_that_had_nothing_else_is_gone() -> TestResult {
    let store = Arc::new(Store::default());
    let (path, node) = three("archive-erase-last", &store)?;
    assert_eq!(erase(&node, "f", &[])??, erased(1, 1, Term::Nil));
    assert_eq!(store.names().len(), 4);
    assert_eq!(count(&status(&node)?, "audit", "packs")?, 2);
    assert_eq!(ids(&list(&node, &[])?)?, ["e", "d", "c", "b", "a"]);
    // The next one comes after those that are left.
    drop(node);
    let node = pack_one(&path, &store, "g", 7)?;
    assert_eq!(ids(&list(&node, &[])?)?, ["g", "e", "d", "c", "b", "a"]);
    Ok(())
}

/// The time Flow `a` finished, as the archive tells it.
fn finished(node: &QueueNode) -> TestResult<i64> {
    match field(&archived(node, "a", &[])?, "updated_at_ms") {
        Term::Int(at) => Ok(at),
        other => Err(format!("{other:?}").into()),
    }
}

#[test]
fn every_run_of_an_id_goes_or_those_of_a_time() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-erase-runs")?;
    let mut ends = Vec::new();
    for run in 1..=4 {
        ends.push(finished(&pack_one(&path, &store, "a", run)?)?);
    }
    let node = at_once(&path, &store)?;
    let [first, second, _, last] = ends.as_slice() else {
        return Err(format!("{ends:?}").into());
    };
    let of = |from: i64, to: i64| [("from_ms", Term::Int(from)), ("to_ms", Term::Int(to))];
    // The last one stays the last one when an earlier one is written again.
    assert_eq!(
        erase(&node, "a", &of(*second, *second))??,
        erased(1, 1, Term::Nil)
    );
    assert_eq!(finished(&node)?, *last);
    let early = archived(&node, "a", &[("to_ms", Term::Int(*second))])?;
    assert_eq!(field(&early, "updated_at_ms"), Term::Int(*first));
    assert_eq!(erase(&node, "a", &[])??, erased(3, 3, Term::Nil));
    assert_eq!(archived(&node, "a", &[])?, Term::Nil);
    assert_eq!(store.names(), Vec::<String>::new());
    Ok(())
}

/// A pack keeps its place when it is written again, and with it which run of
/// an id is the last one.
#[test]
fn a_pack_that_is_written_again_and_again_keeps_its_place() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-erase-order")?;
    let node = packed(&path, &store, &["a", "x", "y", "z"])?;
    let first = finished(&node)?;
    drop(node);
    let node = pack_one(&path, &store, "a", 5)?;
    let last = archived(&node, "a", &[])?;
    let mut names = Vec::new();
    for id in ["x", "y", "z"] {
        assert_eq!(erase(&node, id, &[])??, erased(1, 1, Term::Nil));
        assert_eq!(archived(&node, "a", &[])?, last);
        let early = archived(&node, "a", &[("to_ms", Term::Int(first))])?;
        assert_eq!(field(&early, "updated_at_ms"), Term::Int(first));
        names.push(pack(&early));
    }
    names.dedup();
    assert_eq!(names.len(), 3);
    assert_eq!(store.names().len(), 4);
    Ok(())
}

/// What a client that lists is told when it goes on in a pack that was written
/// again: every Flow that is there, if some of them twice.
#[test]
fn a_cursor_goes_on_in_a_pack_that_was_written_again() -> TestResult {
    let store = Arc::new(Store::default());
    let (_, node) = three("archive-erase-cursor", &store)?;
    let part = list(&node, &[("limit", Term::Int(2))])?;
    assert_eq!(ids(&part)?, ["f", "e"]);
    erase(&node, "c", &[])??;
    let next = [("cursor", field(&part, "cursor"))];
    assert_eq!(ids(&list(&node, &next)?)?, ["e", "d", "b", "a"]);
    Ok(())
}

/// The name its pack had is not the one it has now. A second pack would tell it
/// twice.
#[test]
fn a_flow_that_came_back_knows_its_pack_after_it_was_written_again() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-erase-back")?;
    let node = packed(&path, &store, &["a", "x"])?;
    restore(&node, "a", &[("retention_ttl_ms", Term::Int(1_500))])??;
    assert_eq!(erase(&node, "x", &[])??, erased(1, 1, Term::Nil));
    let objects = store.names();
    until_gone(&node, "a")?;
    assert_eq!(field(&archived(&node, "a", &[])?, "id"), text("a"));
    let told = status(&node)?;
    assert_eq!(
        (store.names(), count(&told, "audit", "flows")?),
        (objects, 1)
    );
    Ok(())
}

/// It would be archived again when its retention ends.
#[test]
fn one_that_is_on_the_node_is_not_archived_any_more() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-erase-here")?;
    let node = packed(&path, &store, &["a", "x"])?;
    // One that came back, one that never went, and one that waits for its pack.
    restore(&node, "a", &[("retention_ttl_ms", Term::Int(1_500))])??;
    finish(&node, "t", "b", 1_500)?;
    let finished = || text("finished");
    assert_eq!(erase(&node, "a", &[])??, erased(1, 1, finished()));
    assert_eq!(erase(&node, "b", &[])??, erased(0, 0, finished()));
    for id in ["a", "b"] {
        until_gone(&node, id)?;
        assert_eq!(archived(&node, id, &[])?, Term::Nil);
    }
    drop(node);
    let node = archiving(&path, &store)?;
    finish(&node, "t", "c", 1)?;
    finish(&node, "t", "d", 1)?;
    until_on_disk(&node, 2)?;
    assert_eq!(erase(&node, "c", &[])??, erased(0, 0, finished()));
    drop(node);
    let node = at_once(&path, &store)?;
    until_packed(&node, "audit", 2)?;
    assert!(!has(&node, "c")? && !has(&node, "d")?);
    assert_eq!(ids(&list(&node, &[])?)?, ["d", "x"]);
    Ok(())
}

#[test]
fn one_that_runs_is_archived_when_it_ends() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-erase-runs-on")?;
    let node = packed(&path, &store, &["a"])?;
    let of = [("id", text("a")), ("partition_key", text("p"))];
    let mut create = of.to_vec();
    create.extend([
        ("type", text("t")),
        ("state", text("work")),
        ("retention_ttl_ms", Term::Int(1)),
    ]);
    run(&node, "FLOW.CREATE", &create)??;
    assert_eq!(erase(&node, "a", &[])??, erased(1, 1, text("running")));
    let mut cancel = of.to_vec();
    cancel.push(("fencing_token", Term::Int(0)));
    run(&node, "FLOW.CANCEL", &cancel)??;
    until_packed(&node, "audit", 1)?;
    assert_eq!(
        field(&archived(&node, "a", &[])?, "state"),
        text("cancelled")
    );
    Ok(())
}
