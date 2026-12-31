//! What an erase could not do is an error, whatever it did.

use wf_application::commands::flow;
use wf_node::composition::ArchiveConfig;

use super::super::super::call;
use super::super::super::issued::acl;
use super::super::{archive, open};
use super::*;
use wf_application::authorization::AccessService;

/// The objects of `store` that have `of` in their name, the oldest first.
fn objects(store: &Store, of: &str) -> Vec<String> {
    let mut names = store.names();
    names.retain(|name| name.contains(of));
    names
}

/// The ids of `three`, the last one first.
const ALL: [&str; 6] = ["f", "e", "d", "c", "b", "a"];

/// Runs `a`, in the first pack and in the last, with the second in between.
fn twice(name: &str, store: &Arc<Store>) -> TestResult<QueueNode> {
    let path = directory(name)?;
    drop(pack_one(&path, store, "a", 1)?);
    drop(pack_one(&path, store, "b", 2)?);
    pack_one(&path, store, "a", 3)
}

#[test]
fn a_pack_that_cannot_be_read_is_said_and_the_others_are_done() -> TestResult {
    let thawed = "the object is in a storage class that must be thawed";
    for (part, frozen, why) in [
        ("/flows/", true, thawed),
        ("/flows/", false, "the pack is damaged"),
        ("/index/", true, thawed),
        ("/index/", false, "the pack is damaged"),
    ] {
        let store = Arc::new(Store::default());
        let node = twice("archive-erase-unread", &store)?;
        let first = objects(&store, part).first().cloned().ok_or("no object")?;
        let whole = store.object(&first);
        if frozen {
            store.freeze(Some(&first));
        } else {
            // Its end is gone, or a byte of it is another.
            let cut = whole.len().saturating_sub(1);
            store.turn(&first, |bytes| Some(bytes.get(..cut)?.to_vec()));
        }
        let said = says(erase(&node, "a", &[])?);
        assert_eq!(said, format!("ERR not all is erased: {first}: {why}"));
        // The last one is gone, and nothing else.
        assert_eq!(store.names().len(), 4, "{part}");
        assert_eq!(field(&archived(&node, "b", &[])?, "id"), text("b"));
        store.freeze(None);
        store.turn(&first, |_| Some(whole.clone()));
        assert_eq!(erase(&node, "a", &[])??, erased(1, 1, Term::Nil));
        assert_eq!(archived(&node, "a", &[])?, Term::Nil);
        assert_eq!(store.names().len(), 2);
    }
    Ok(())
}

/// Nothing is lost at any point where the store fails, and asking again ends it.
#[test]
fn a_store_that_fails_loses_nothing() -> TestResult {
    let store = Arc::new(Store::default());
    let (_, node) = three("archive-erase-fails", &store)?;
    let before = others(&node, "")?;
    let objects = store.names();
    store.fail(true);
    let said = says(erase(&node, "c", &[])?);
    assert!(said.contains("the store cannot be reached"), "{said}");
    store.fail(false);
    assert_eq!((others(&node, "")?, store.names()), (before, objects));
    // It fails when it is about to write the index of the new pack.
    store.hold(Some(".fpi"));
    std::thread::scope(|scope| -> TestResult {
        let asked = scope.spawn(|| erase(&node, "c", &[]).map_err(|error| error.to_string()));
        assert!(store.holds());
        store.fail(true);
        store.hold(None);
        let said = says(asked.join().map_err(|_| "it panicked")??);
        assert!(said.contains("the store cannot be reached"), "{said}");
        Ok(())
    })?;
    store.fail(false);
    assert_eq!(ids(&list(&node, &[])?)?, ALL);
    // What it left is deleted by the archiver or by whoever asks again.
    assert_eq!(erase(&node, "c", &[])??, erased(1, 1, Term::Nil));
    until(&node, |told| Ok(count(told, "audit", "begun")? == 0))?;
    assert_eq!(store.names().len(), 6);
    assert_eq!(ids(&list(&node, &[])?)?, ["f", "e", "d", "b", "a"]);
    Ok(())
}

/// The Flow is in no pack any more, and still in the bucket.
#[test]
fn it_is_not_done_before_the_old_pack_is_deleted() -> TestResult {
    let store = Arc::new(Store::default());
    let (path, node) = three("archive-erase-kept", &store)?;
    store.keep(true);
    let said = says(erase(&node, "c", &[])?);
    assert!(said.contains("the store cannot be reached"), "{said}");
    assert_eq!(archived(&node, "c", &[])?, Term::Nil);
    assert_eq!(ids(&list(&node, &[])?)?, ["f", "e", "d", "b", "a"]);
    assert!(says(erase(&node, "c", &[])?).contains("the store cannot be reached"));
    assert_eq!(store.names().len(), 8);
    // Another node goes on with it: that it is given up is in the log.
    drop(node);
    store.keep(false);
    store.open_again();
    let mut node = open(&path, 2)?;
    node.archive_to(ArchiveConfig {
        max_wait: Duration::from_millis(1),
        abandoned_after: Duration::from_millis(1),
        ..archive(&store)
    })?;
    until(&node, |told| Ok(count(told, "audit", "begun")? == 0))?;
    assert_eq!(store.names().len(), 6);
    assert_eq!(erase(&node, "c", &[])??, erased(0, 0, Term::Nil));
    Ok(())
}

/// Nobody knows what is in it until it is deleted.
#[test]
fn a_pack_that_another_member_began_is_waited_for() -> TestResult {
    let path = directory("archive-erase-begun")?;
    let store = Arc::new(Store::default());
    let node = archiving(&path, &store)?;
    policy(&node, "t", text("audit"))?;
    finish(&node, "t", "a", 1)?;
    until_on_disk(&node, 1)?;
    drop(node);
    store.hold(Some(".fpi"));
    let node = at_once(&path, &store)?;
    assert!(store.holds());
    drop(node);
    store.hold(None);
    let node = at_once(&path, &store)?;
    until_packed_beside(&node)?;
    let said = says(erase(&node, "a", &[])?);
    assert!(
        said.contains("was begun and not finished") && said.contains("ask again"),
        "{said}"
    );
    // The one that is stored was done.
    assert_eq!(archived(&node, "a", &[])?, Term::Nil);
    Ok(())
}

/// Waits until the one Flow is in a pack, beside one that was left.
fn until_packed_beside(node: &QueueNode) -> TestResult {
    until(node, |told| {
        Ok(count(told, "audit", "flows")? == 1 && count(told, "audit", "waiting")? == 0)
    })?;
    Ok(())
}

/// A rule of the bucket deleted one of the two.
#[test]
fn of_a_pack_that_lost_an_object_the_other_is_written_again() -> TestResult {
    let store = Arc::new(Store::default());
    let (path, node) = three("archive-erase-halves", &store)?;
    drop(node);
    let index = objects(&store, "/index/")
        .first()
        .cloned()
        .ok_or("no index")?;
    let flows = objects(&store, "/flows/")
        .get(1)
        .cloned()
        .ok_or("no Flows")?;
    for object in [&index, &flows] {
        store.turn(object, |_| None);
    }
    let node = at_once(&path, &store)?;
    // The Flows of the first are there for whoever looks into the bucket.
    assert_eq!(erase(&node, "a", &[])??, erased(1, 1, Term::Nil));
    assert_eq!(field(&archived(&node, "b", &[])?, "id"), text("b"));
    assert_eq!(ids(&list(&node, &[])?)?, ["f", "e", "d", "c", "b"]);
    // The index of the second names it.
    assert_eq!(erase(&node, "c", &[])??, erased(1, 1, Term::Nil));
    assert_eq!(ids(&list(&node, &[])?)?, ["f", "e", "d", "b"]);
    assert_eq!(objects(&store, "/flows/").len(), 2);
    assert_eq!(objects(&store, "/index/").len(), 3);
    assert_eq!(archived(&node, "e", &[])?, Term::Nil);
    Ok(())
}

#[test]
fn a_node_without_an_archive_says_so() -> TestResult {
    let node = open(&directory("archive-erase-none")?, 2)?;
    let said = "ERR this node has no archive: FERRICSTORE_ARCHIVE_URL and \
                FERRICSTORE_ARCHIVE_CLASSES set one";
    assert_eq!(says(erase(&node, "a", &[])?), said);
    Ok(())
}

/// It cannot be taken back, so it is not for whoever may do anything to a Flow.
#[test]
fn it_is_for_admins() -> TestResult {
    let store = Arc::new(Store::default());
    let node = packed(&directory("archive-erase-rights")?, &store, &["a"])?;
    let users = [
        ("worker", "+@flow", false),
        ("cleaner", "+flow.retention_cleanup", false),
        ("admin", "+@admin", true),
    ];
    for (name, rules, may) in users {
        acl(
            &node,
            "default",
            &format!("SETUSER {name} on >secret ~p {rules}"),
        )??;
        let session = call(|reply| node.authenticate(name.as_bytes(), b"secret".to_vec(), reply))??;
        let session = session.ok_or("no sign-in")?;
        assert_eq!(
            node.check(&session, "FLOW.ARCHIVE.ERASE").is_ok(),
            may,
            "{name}"
        );
        for (partition, allowed) in [("p", true), ("q", false)] {
            let options = map(&[("id", text("a")), ("partition_key", text(partition))]);
            let mut command = flow::parse("FLOW.ARCHIVE.ERASE", &options)?;
            let checked = node.check_flow(&session, "FLOW.ARCHIVE.ERASE", &mut command);
            assert!(!may || checked.is_ok() == allowed, "{name} {partition}");
        }
    }
    Ok(())
}
