//! A store that does not give what is asked for, and more questions than there
//! are threads for.

use std::sync::Arc;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::ServiceError;

use super::list::{ids, list, three};
use super::{
    Store, TestResult, archived, at_once, directory, field, map, open, pack, packed, run, says,
    text,
};

/// What `node` says in place of Flow `id` of partition `p`.
fn refused(node: &wf_node::composition::QueueNode, id: &str) -> TestResult<String> {
    let get = [("id", text(id)), ("partition_key", text("p"))];
    Ok(says(run(node, "FLOW.ARCHIVE.GET", &get)?))
}

/// The packs that could not be read, by the names of `list`.
fn unreadable(told: &Term) -> TestResult<Vec<String>> {
    let Term::List(packs) = told else {
        return Err(format!("{told:?}").into());
    };
    let names = packs.iter().map(|pack| {
        // Another class is nobody's business, nor where the objects are.
        let Term::Bin(why) = field(pack, "why") else {
            return Err(format!("{pack:?}").into());
        };
        let why = String::from_utf8(why)?;
        assert!(!why.is_empty() && !why.contains(['/', '.']), "{why}");
        match field(pack, "pack") {
            Term::Bin(name) => Ok(String::from_utf8(name)?),
            other => Err(format!("{other:?}").into()),
        }
    });
    names.collect()
}

fn turned(mut bytes: Vec<u8>) -> Vec<u8> {
    if let Some(last) = bytes.last_mut() {
        *last ^= 0xff;
    }
    bytes
}

/// It needs the indexes alone.
#[test]
fn flows_that_must_be_thawed_are_listed_and_say_so() -> TestResult {
    let store = Arc::new(Store::default());
    let (_, node) = three("archive-frozen", &store)?;
    store.freeze(Some("/flows/"));
    assert_eq!(ids(&list(&node, &[])?)?.len(), 6);
    let names = store.names();
    let flows = names.iter().rfind(|name| name.contains("/flows/"));
    assert_eq!(
        refused(&node, "f")?,
        format!(
            "ERR the Flow is in the archive and cannot be read: {}: the object is in a storage \
             class that must be thawed",
            flows.ok_or("no pack")?
        )
    );
    store.freeze(None);
    assert_eq!(field(&archived(&node, "f", &[])?, "id"), text("f"));
    Ok(())
}

/// A rule of the bucket deletes what is old: that is no failure.
#[test]
fn what_a_rule_deleted_is_not_there() -> TestResult {
    let store = Arc::new(Store::default());
    let (_, node) = three("archive-expired", &store)?;
    let names = store.names();
    let objects = |of: &'static str| names.iter().filter(move |name| name.contains(of));
    // Of the first pack the index, of the second the Flows.
    let index = objects("/index/").next().ok_or("no index")?;
    let flows = objects("/flows/").nth(1).ok_or("no Flows")?;
    store.turn(index, |_| None);
    store.turn(flows, |_| None);
    for id in ["a", "c", "none"] {
        assert_eq!(archived(&node, id, &[])?, Term::Nil, "{id}");
    }
    let told = list(&node, &[])?;
    assert_eq!(ids(&told)?, ["f", "e", "d", "c"]);
    assert_eq!(field(&told, "unreadable"), Term::List(Vec::new()));
    // It is asked for no more, for a while.
    let before = store.asked();
    assert_eq!(archived(&node, "a", &[])?, Term::Nil);
    assert_eq!(store.asked(), before);
    Ok(())
}

/// A pack that cannot be read may have what is asked for.
#[test]
fn a_damaged_pack_is_told_and_the_others_are_read() -> TestResult {
    let store = Arc::new(Store::default());
    let (_, node) = three("archive-damaged-index", &store)?;
    let names = store.names();
    let mut indexes = names.iter().filter(|name| name.contains("/index/"));
    let second = indexes.nth(1).ok_or("no index")?;
    // Its filter is well, and the rest is not.
    store.turn(second, |bytes| Some(turned(bytes)));
    let told = list(&node, &[])?;
    assert_eq!(ids(&told)?, ["f", "b", "a"]);
    let packs = unreadable(&field(&told, "unreadable"))?;
    assert_eq!(packs.len(), 1);
    assert!(packs.iter().all(|name| second.contains(name)));
    // The filter says that `a` is not in it, and that `c` may be.
    assert_eq!(field(&archived(&node, "a", &[])?, "id"), text("a"));
    let said = refused(&node, "c")?;
    assert!(
        said.starts_with("ERR the Flow is in no pack that can be read, and 1 cannot: ")
            && packs.iter().all(|name| said.contains(name))
            && !said.contains('/'),
        "{said}"
    );
    assert_eq!(archived(&node, "none", &[])?, Term::Nil);

    Ok(())
}

/// Flow `a` of the older pack is told, with the newer one that may have it too.
#[test]
fn a_flow_is_told_with_the_packs_that_may_have_a_later_one() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-damaged-later")?;
    let node = packed(&path, &store, &["a"])?;
    let first = archived(&node, "a", &[])?;
    let before = store.names();
    super::finish(&node, "t", "b", 1)?;
    super::until_packed(&node, "audit", 2)?;
    drop(node);
    let names = store.names();
    let later = names.iter().filter(|name| !before.contains(name));
    let index = later.clone().find(|name| name.contains("/index/"));
    // Not even its filter can be read.
    store.turn(index.ok_or("no index")?, |bytes| Some(vec![0; bytes.len()]));
    let node = at_once(&path, &store)?;
    let told = archived(&node, "a", &[])?;
    assert_eq!(pack(&told), pack(&first));
    let packs = unreadable(&field(&field(&told, "archive"), "unreadable"))?;
    assert_eq!(packs.len(), 1);
    assert!(index.is_some_and(|index| packs.iter().all(|name| index.contains(name))));
    Ok(())
}

/// Flow `a` ran twice, and the object with its later run is not there any more:
/// the first is told, and that there was another.
#[test]
fn a_later_flow_that_was_deleted_is_told_with_the_one_before() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-deleted-later")?;
    let node = packed(&path, &store, &["a"])?;
    let first = archived(&node, "a", &[])?;
    let before = store.names();
    super::finish(&node, "t", "a", 1)?;
    super::until_packed(&node, "audit", 2)?;
    let names = store.names();
    let flows = names
        .iter()
        .find(|name| name.contains("/flows/") && !before.contains(name))
        .ok_or("no later Flow")?;
    let later = archived(&node, "a", &[])?;
    assert_ne!(pack(&later), pack(&first));
    store.turn(flows, |_| None);
    let told = archived(&node, "a", &[])?;
    assert_eq!(pack(&told), pack(&first));
    assert_eq!(
        field(&told, "updated_at_ms"),
        field(&first, "updated_at_ms")
    );
    let packs = unreadable(&field(&field(&told, "archive"), "unreadable"))?;
    assert_eq!(packs.len(), 1);
    assert!(packs.iter().all(|name| flows.contains(name)));
    Ok(())
}

/// One object that was cut is no store that is away.
#[test]
fn an_empty_index_is_a_damaged_one() -> TestResult {
    let store = Arc::new(Store::default());
    let (_, node) = three("archive-empty-index", &store)?;
    let names = store.names();
    let mut indexes = names.iter().filter(|name| name.contains("/index/"));
    store.turn(indexes.nth(1).ok_or("no index")?, |_| Some(Vec::new()));
    let told = archived(&node, "a", &[])?;
    assert_eq!(field(&told, "id"), text("a"));
    let packs = unreadable(&field(&field(&told, "archive"), "unreadable"))?;
    assert_eq!(packs.len(), 1);
    let said = refused(&node, "c")?;
    assert!(
        said.starts_with("ERR the Flow is in no pack that can be read, and 1 cannot: "),
        "{said}"
    );
    assert_eq!(ids(&list(&node, &[])?)?, ["f", "b", "a"]);
    // So is one with Flows that ends before the one that is asked for.
    store.turn(".fpk", |_| Some(Vec::new()));
    let said = refused(&node, "a")?;
    assert!(
        said.starts_with("ERR the Flow is in the archive and cannot be read: "),
        "{said}"
    );
    Ok(())
}

#[test]
fn a_flow_that_is_not_what_was_written_says_so() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-damaged-flows")?;
    let node = packed(&path, &store, &["a"])?;
    store.turn(".fpk", |bytes| Some(turned(bytes)));
    let said = refused(&node, "a")?;
    assert!(
        said.starts_with("ERR the Flow is in the archive and cannot be read: ")
            && said.contains(".fpk: "),
        "{said}"
    );
    Ok(())
}

/// Nobody can say what is in packs then.
#[test]
fn a_store_that_is_away_is_told_and_nothing_else() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-read-down")?;
    let node = packed(&path, &store, &["a"])?;
    store.fail(true);
    let said = "ERR the archive cannot be read now: the store cannot be reached";
    assert_eq!(refused(&node, "a")?, said);
    let list = run(&node, "FLOW.ARCHIVE.LIST", &[("type", text("t"))])?;
    assert_eq!(says(list), said);
    store.fail(false);
    assert_eq!(field(&archived(&node, "a", &[])?, "id"), text("a"));
    drop(node);

    let node = open(&path, 2)?;
    let said = "ERR this node has no archive: FERRICSTORE_ARCHIVE_URL and \
                FERRICSTORE_ARCHIVE_CLASSES set one";
    assert_eq!(refused(&node, "a")?, said);
    Ok(())
}

/// Four are answered at a time and 64 wait; a stop of the node ends them all.
#[test]
fn one_too_many_is_told_to_come_back() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-read-busy")?;
    let node = packed(&path, &store, &["a"])?;
    store.hold_reads(true);
    let (answers, answered) = mpsc::channel();
    let ask = |count: usize| -> TestResult {
        for _ in 0..count {
            let get = map(&[("id", text("a")), ("partition_key", text("p"))]);
            let answers = answers.clone();
            let reply = Box::new(move |answer| {
                let _told = answers.send(answer);
            });
            node.execute(flow::parse("FLOW.ARCHIVE.GET", &get)?, reply);
        }
        Ok(())
    };
    let wait = Duration::from_secs(20);
    ask(4)?;
    assert!(store.reads(4));
    ask(65)?;
    assert_eq!(answered.recv_timeout(wait)?, Err(ServiceError::Busy));
    assert_eq!(answered.try_recv().ok(), None);
    let stopping = Instant::now();
    drop(node);
    let took = stopping.elapsed();
    assert!(took < Duration::from_secs(10), "it stopped after {took:?}");
    for _ in 0..68 {
        assert_eq!(answered.recv_timeout(wait)?, Err(ServiceError::Unavailable));
    }
    Ok(())
}
