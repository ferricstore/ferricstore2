//! A store that fails or hangs, a node that stops in the middle, a Flow that
//! changes and one that cannot be read.

use std::sync::Arc;
use std::time::{Duration, Instant};

use wf_application::commands::flow::Term;
use wf_node::composition::{ArchiveConfig, ArchiveStanding};

use super::super::aside::has;
use super::super::status::{count, until};
use super::super::{
    Store, TestResult, archive, archiving, at_once, directory, field, finish, finish_in, map, open,
    policy, run, text,
};
use super::{ids, packed, until_on_disk, until_packed, waiting};

#[test]
fn while_the_store_is_down_flows_wait() -> TestResult {
    let path = directory("archive-down")?;
    let store = Arc::new(Store::default());
    // On disk by then: one that goes there meanwhile is in two packs.
    waiting(&path, &store, &["a"])?;
    store.fail(true);
    let node = at_once(&path, &store)?;
    let told = until(&node, |told| Ok(field(told, "last_error") != Term::Nil))?;
    assert_eq!(
        field(&told, "last_error"),
        text("the store cannot be reached")
    );
    assert!(matches!(field(&told, "last_error_at_ms"), Term::Int(at) if at > 1_700_000_000_000));
    let measured = node.measure().archive.ok_or("no archive")?;
    assert!(measured.failing);
    assert_eq!((measured.waiting, measured.packs), (1, 0));
    let since = measured.waiting_since.and_then(|at| i64::try_from(at).ok());
    assert_eq!(since, Some(count(&told, "audit", "waiting_since_ms")?));
    // It is tried again and again, and one name is begun at most.
    let since = Instant::now();
    while since.elapsed() < Duration::from_millis(300) {
        let told = until(&node, |_| Ok(true))?;
        assert!(count(&told, "audit", "begun")? <= 1, "{told:?}");
        assert_eq!(count(&told, "audit", "packs")?, 0);
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(has(&node, "a")?);

    store.fail(false);
    until_packed(&node, "audit", 1)?;
    until(&node, |told| Ok(field(told, "last_error") == Term::Nil))?;
    assert!(!has(&node, "a")?);
    // Nothing is left of the tries that failed.
    let names = store.names();
    assert_eq!(names.len(), 2, "{names:?}");
    let sizes = names.iter().map(|name| store.object(name).len());
    let expected = ArchiveStanding {
        packs: 1,
        flows: 1,
        bytes: u64::try_from(sizes.sum::<usize>())?,
        ..ArchiveStanding::default()
    };
    // What the archiver counted when it looked last: it looks again soon.
    until(&node, |_| {
        Ok(node.measure().archive.is_some_and(|told| told.waiting == 0))
    })?;
    assert_eq!(node.measure().archive, Some(expected));
    Ok(())
}

/// The first object is written, the second is not.
#[test]
fn half_a_pack_is_deleted_before_the_next_try() -> TestResult {
    let path = directory("archive-half")?;
    let store = Arc::new(Store::default());
    waiting(&path, &store, &["a"])?;
    store.hold(Some(".fpi"));
    let node = at_once(&path, &store)?;
    assert!(store.holds());
    let half = store.names();
    assert_eq!(half.len(), 1);
    store.fail(true);
    store.hold(None);
    until(&node, |told| Ok(field(told, "last_error") != Term::Nil))?;
    store.fail(false);
    until_packed(&node, "audit", 1)?;
    let names = store.names();
    assert_eq!(names.len(), 2, "{names:?}");
    assert!(!names.contains(half.first().ok_or("no object")?));
    assert_eq!(ids(&packed(&store, "audit")?), ["a"]);
    Ok(())
}

/// A node that ends while a pack is written, and what it left.
#[test]
fn what_a_stop_left_is_deleted_once_it_is_old() -> TestResult {
    let path = directory("archive-left")?;
    let store = Arc::new(Store::default());
    waiting(&path, &store, &["a", "b"])?;
    store.hold(Some(".fpi"));
    let node = at_once(&path, &store)?;
    assert!(store.holds());
    let stopping = Instant::now();
    drop(node);
    let took = stopping.elapsed();
    assert!(took < Duration::from_secs(10), "it stopped after {took:?}");
    let half = store.names();
    assert_eq!(half.len(), 1);

    // Another node may be writing it still: its name stays for a while.
    store.hold(None);
    let node = at_once(&path, &store)?;
    // Its Flows are gone by then: one that is there still is in two packs.
    let told = until(&node, |told| {
        let is = |what: &str| count(told, "audit", what);
        Ok(is("flows")? == 2 && is("waiting")? == 0)
    })?;
    assert_eq!(count(&told, "audit", "begun")?, 1);
    assert_eq!(store.names().len(), 3);
    drop(node);

    store.open_again();
    let mut node = open(&path, 2)?;
    node.archive_to(ArchiveConfig {
        max_wait: Duration::from_millis(1),
        abandoned_after: Duration::from_millis(1),
        ..archive(&store)
    })?;
    until(&node, |told| Ok(count(told, "audit", "begun")? == 0))?;
    let names = store.names();
    assert_eq!(names.len(), 2, "{names:?}");
    assert!(!names.contains(half.first().ok_or("no object")?));
    assert_eq!(ids(&packed(&store, "audit")?), ["a", "b"]);
    Ok(())
}

#[test]
fn a_flow_that_changed_while_its_pack_was_written_stays() -> TestResult {
    let path = directory("archive-changed")?;
    let store = Arc::new(Store::default());
    let node = archiving(&path, &store)?;
    policy(&node, "t", text("audit"))?;
    for id in ["a", "b"] {
        let of = [("id", text(id)), ("partition_key", text("p"))];
        let mut create = of.to_vec();
        create.extend([
            ("type", text("t")),
            ("state", text("work")),
            ("retention_ttl_ms", Term::Int(1)),
        ]);
        run(&node, "FLOW.CREATE", &create)??;
        let mut cancel = of.to_vec();
        cancel.push(("fencing_token", Term::Int(0)));
        run(&node, "FLOW.CANCEL", &cancel)??;
    }
    until(&node, |told| Ok(count(told, "audit", "waiting")? == 2))?;
    drop(node);
    store.hold(Some(".fpi"));
    let node = at_once(&path, &store)?;
    assert!(store.holds());
    let of = [("id", text("a")), ("partition_key", text("p"))];
    let events = run(&node, "FLOW.HISTORY", &of)??;
    let Term::List(events) = &events else {
        return Err(format!("{events:?}").into());
    };
    let Some(Term::List(first)) = events.first() else {
        return Err(format!("{events:?}").into());
    };
    let mut rewind = of.to_vec();
    rewind.push(("to_event", first.first().cloned().ok_or("no event")?));
    run(&node, "FLOW.REWIND", &rewind)??;
    store.hold(None);
    until_packed(&node, "audit", 2)?;
    assert!(!has(&node, "b")?);
    let kept = run(&node, "FLOW.GET", &of)??;
    assert_eq!(field(&kept, "state"), text("work"));
    assert_eq!(ids(&packed(&store, "audit")?), ["a", "b"]);
    Ok(())
}

/// A Flow goes when its type leaves the class, and its id is taken again.
#[test]
fn a_new_flow_of_the_same_id_stays() -> TestResult {
    let path = directory("archive-again")?;
    let store = Arc::new(Store::default());
    waiting(&path, &store, &["a"])?;
    store.hold(Some(".fpi"));
    let node = at_once(&path, &store)?;
    assert!(store.holds());
    policy(&node, "t", Term::Nil)?;
    let started = Instant::now();
    while has(&node, "a")? && started.elapsed() < Duration::from_secs(20) {
        std::thread::sleep(Duration::from_millis(5));
    }
    policy(&node, "t", text("audit"))?;
    finish(&node, "t", "a", 3_600_000)?;
    store.hold(None);
    until_packed(&node, "audit", 1)?;
    assert!(has(&node, "a")?);
    Ok(())
}

/// Has the Flows in cold files, which a snapshot names, and turns one byte of
/// the one that `text` is of.
pub(in super::super) fn damage(path: &std::path::Path, text: &[u8]) -> TestResult {
    let node = open(path, 2)?;
    node.snapshot()?;
    drop(node);
    let mut turned = 0;
    for entry in std::fs::read_dir(path.join("cold"))? {
        let file = entry?.path();
        if file.extension().is_none_or(|end| end != "cold") {
            continue;
        }
        let mut bytes = std::fs::read(&file)?;
        let at = bytes.windows(text.len()).position(|part| part == text);
        if let Some(byte) = at.and_then(|at| bytes.get_mut(at)) {
            *byte ^= 0xff;
            turned += 1;
            std::fs::write(&file, &bytes)?;
        }
    }
    assert_eq!(turned, 1);
    Ok(())
}

#[test]
fn a_flow_that_cannot_be_read_stays_and_the_others_go() -> TestResult {
    let path = directory("archive-damaged")?;
    let store = Arc::new(Store::default());
    waiting(&path, &store, &["a", "damaged", "z"])?;
    damage(&path, b"damaged")?;
    let node = at_once(&path, &store)?;
    // The Flows of a pack go once it is stored, so for a moment they are in it
    // and wait too.
    let told = until(&node, |told| {
        let is = |what: &str| count(told, "audit", what);
        Ok(is("flows")? == 2 && is("unreadable")? == 1 && is("waiting")? == 1)
    })?;
    assert_eq!(field(&told, "last_error"), Term::Nil);
    assert_eq!(ids(&packed(&store, "audit")?), ["a", "z"]);
    // It costs no pack to look at it again.
    std::thread::sleep(Duration::from_millis(200));
    let told = until(&node, |_| Ok(true))?;
    assert_eq!(count(&told, "audit", "packs")?, 1);
    assert_eq!(count(&told, "audit", "begun")?, 0);
    // The metrics tell it by itself: nothing else waits, however long it does.
    let measured = node.measure().archive.ok_or("no archive")?;
    assert_eq!((measured.waiting, measured.unreadable), (1, 1));
    assert_eq!(measured.waiting_since, None);
    // One that waits no more is not one that could not be read.
    policy(&node, "u", text("audit"))?;
    policy(&node, "t", Term::Nil)?;
    let told = until(&node, |told| Ok(count(told, "audit", "unreadable")? == 0))?;
    assert_eq!(count(&told, "audit", "waiting")?, 0);
    Ok(())
}

/// A value that is there and cannot be read is not one that is gone: its Flow
/// stays, for a pack without it would lose it.
#[test]
fn a_flow_stays_while_a_value_it_refers_to_cannot_be_read() -> TestResult {
    let path = directory("archive-damaged-value")?;
    let store = Arc::new(Store::default());
    let node = archiving(&path, &store)?;
    policy(&node, "t", text("audit"))?;
    finish(&node, "of-the-value", "owner", 3_600_000)?;
    let of = [("id", text("owner")), ("partition_key", text("p"))];
    let reference = field(&run(&node, "FLOW.GET", &of)??, "result_ref");
    let more = [
        ("value_refs", map(&[("came", reference)])),
        ("retention_ttl_ms", Term::Int(1)),
    ];
    finish_in(&node, "t", ("p", "refers"), &more)?;
    finish(&node, "t", "a", 1)?;
    until_on_disk(&node, 2)?;
    drop(node);
    damage(&path, b"of-the-value")?;
    let node = at_once(&path, &store)?;
    let told = until(&node, |told| {
        Ok(count(told, "audit", "flows")? == 1 && count(told, "audit", "waiting")? < 2)
    })?;
    assert_eq!(count(&told, "audit", "waiting")?, 1, "{told:?}");
    assert_eq!(ids(&packed(&store, "audit")?), ["a"]);
    assert!(has(&node, "refers")?);
    until(&node, |told| Ok(count(told, "audit", "unreadable")? == 1))?;
    Ok(())
}
