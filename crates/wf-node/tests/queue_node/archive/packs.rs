//! What waits goes into packs, and leaves the node once the store and the log
//! have the pack; a store that fails, a crash and a change of a Flow lose
//! nothing.

pub(super) mod failing;
pub(super) mod group;

use std::sync::Arc;
use std::time::Duration;

use wf_application::commands::flow::{Term, value_codec};
use wf_archive::pack::{self, Taken};
use wf_node::composition::{ArchiveConfig, QueueNode};

use super::aside::has;
use super::status::{class, count, status, until};
use super::{
    Store, TestResult, archive, archiving, at_once, directory, field, finish, finish_in, map, open,
    policy, run, text,
};

/// The Flows of every pack of `class` that is whole, by id.
fn packed(store: &Store, class: &str) -> TestResult<Vec<Taken>> {
    let mut flows = Vec::new();
    let names = store.names();
    let below = format!("test/{class}/flows/");
    for name in &names {
        let base = name.strip_prefix(&below);
        let Some(base) = base.and_then(|base| base.strip_suffix(".fpk")) else {
            continue;
        };
        if names.contains(&format!("test/{class}/index/{base}.fpi")) {
            pack::flows(&store.object(name), |flow| flows.push(flow))?;
        }
    }
    flows.sort_by(|a, b| (&a.id, a.finished_at_ms).cmp(&(&b.id, b.finished_at_ms)));
    Ok(flows)
}

fn ids(flows: &[Taken]) -> Vec<String> {
    let ids = flows.iter();
    ids.map(|flow| String::from_utf8_lossy(&flow.id).into_owned())
        .collect()
}

/// Waits until nothing waits in `class` and none of its packs is begun.
pub(super) fn until_packed(node: &QueueNode, class: &str, flows: i64) -> TestResult<Term> {
    until(node, |told| {
        let is = |what: &str| count(told, class, what);
        Ok(is("flows")? >= flows && is("waiting")? == 0 && is("begun")? == 0)
    })
}

/// Finishes Flows `ids` of type `t` and waits until all wait, on a node that
/// packs none; then ends it.
fn waiting(path: &std::path::Path, store: &Arc<Store>, ids: &[&str]) -> TestResult {
    let node = archiving(path, store)?;
    policy(&node, "t", text("audit"))?;
    for id in ids {
        finish(&node, "t", id, 1)?;
    }
    until_on_disk(&node, i64::try_from(ids.len())?)
}

/// Waits until `flows` Flows wait in the class `audit`, all of them on disk,
/// where each takes 300 bytes at least.
pub(super) fn until_on_disk(node: &QueueNode, flows: i64) -> TestResult {
    until(node, |told| {
        let is = |what: &str| count(told, "audit", what);
        Ok(is("waiting")? == flows && is("waiting_bytes")? >= flows * 300)
    })?;
    Ok(())
}

/// That `name` is `<prefix>/<class>/<part>/<yyyy>/<mm>/<dd>/<UUIDv7>` with the
/// end of its part.
fn well_named(name: &str, class: &str, (part, end): (&str, &str)) -> bool {
    let parts: Vec<&str> = name.split('/').collect();
    let [prefix, of, own, year, month, day, file] = parts.as_slice() else {
        return false;
    };
    let Some(uuid) = file.strip_suffix(end) else {
        return false;
    };
    let digits = |text: &str, count: usize| {
        text.len() == count && text.bytes().all(|byte| byte.is_ascii_digit())
    };
    let dated = digits(year, 4) && digits(month, 2) && digits(day, 2);
    let version = uuid.len() == 36 && uuid.as_bytes().get(14) == Some(&b'7');
    (*prefix, *of, *own) == ("test", class, part) && dated && version
}

#[test]
fn what_waits_goes_into_a_pack_with_all_a_read_could_tell() -> TestResult {
    let path = directory("archive-packs")?;
    let store = Arc::new(Store::default());
    let node = archiving(&path, &store)?;
    policy(&node, "t", text("audit"))?;
    policy(&node, "u", text("cold"))?;
    let put = [("value", text("a list")), ("partition_key", text("p"))];
    let reference = field(&run(&node, "FLOW.VALUE.PUT", &put)??, "ref");
    let more = [
        ("value_refs", map(&[("list", reference.clone())])),
        ("retention_ttl_ms", Term::Int(1)),
    ];
    finish_in(&node, "t", ("p", "refers"), &more)?;
    finish(&node, "t", "a", 1)?;
    finish(&node, "u", "b", 1)?;
    until(&node, |told| {
        Ok(count(told, "audit", "waiting")? == 2 && count(told, "cold", "waiting")? == 1)
    })?;
    assert_eq!(store.names(), Vec::<String>::new());
    drop(node);

    let node = at_once(&path, &store)?;
    until_packed(&node, "cold", 1)?;
    let told = until_packed(&node, "audit", 2)?;
    for id in ["a", "b", "refers"] {
        assert!(!has(&node, id)?, "{id}");
    }
    let names = store.names();
    let [fpk, fpi, of_u_k, of_u_i] = names.as_slice() else {
        return Err(format!("{names:?}").into());
    };
    let (index, flows) = (("index", ".fpi"), ("flows", ".fpk"));
    assert!(well_named(fpi, "audit", index) && well_named(fpk, "audit", flows));
    assert!(well_named(of_u_i, "cold", index) && well_named(of_u_k, "cold", flows));
    let size = |name: &str| i64::try_from(store.object(name).len());
    assert_eq!(count(&told, "audit", "packs")?, 1);
    assert_eq!(count(&told, "audit", "flows")?, 2);
    assert_eq!(count(&told, "audit", "bytes")?, size(fpi)? + size(fpk)?);
    assert_eq!(field(&told, "last_error"), Term::Nil);

    let flows = packed(&store, "audit")?;
    let [a, refers] = flows.as_slice() else {
        return Err(format!("{flows:?}").into());
    };
    assert_eq!(
        (a.id.as_slice(), a.partition.as_slice()),
        (&b"a"[..], &b"p"[..])
    );
    assert_eq!(
        (a.flow_type.as_slice(), a.state.as_slice()),
        (&b"t"[..], &b"completed"[..])
    );
    let finished = i64::try_from(a.finished_at_ms.max(refers.finished_at_ms))?;
    assert_eq!(count(&told, "audit", "finished_to_ms")?, finished);
    let holds = |body: &[u8], text: &[u8]| body.windows(text.len()).any(|part| part == text);
    // The last level that changed an image, not the newest: 0.2.18 reads this.
    assert!(a.body.starts_with(&[1, 0, 5]));
    assert!(holds(&a.body, b"what it is about") && holds(&a.body, b"what came of it"));
    assert!(a.body.ends_with(&[0, 0, 0, 0]), "no value by reference");
    let Term::Bin(reference) = reference else {
        return Err("no reference".into());
    };
    let mut value = vec![0, 0, 0, 1];
    value.extend(u32::try_from(reference.len())?.to_be_bytes());
    value.extend(&reference);
    value.extend(b"\0\0\0\x06a list");
    assert!(refers.body.ends_with(&value), "{:?}", refers.body);
    Ok(())
}

/// A value that is no text is kept as the node had it: a map, a number,
/// and bytes that begin as the node marks what is no text.
#[test]
fn a_pack_has_values_of_every_kind_that_a_flow_refers_to() -> TestResult {
    let path = directory("archive-packs-values")?;
    let store = Arc::new(Store::default());
    let node = at_once(&path, &store)?;
    policy(&node, "t", text("audit"))?;
    let values = [
        ("address", map(&[("city", text("Haifa"))])),
        ("count", Term::Int(7)),
        ("odd", Term::Bin(b"\xF7FT is text".to_vec())),
    ];
    let mut refs = Vec::new();
    for (name, value) in &values {
        let put = [("value", value.clone()), ("partition_key", text("p"))];
        let reference = field(&run(&node, "FLOW.VALUE.PUT", &put)??, "ref");
        refs.push((*name, reference));
    }
    let more = [
        ("value_refs", map(&refs)),
        ("retention_ttl_ms", Term::Int(1)),
    ];
    finish_in(&node, "t", ("p", "refers"), &more)?;
    until_packed(&node, "audit", 1)?;
    let flows = packed(&store, "audit")?;
    let mut expected = vec![0, 0, 0, 3];
    for ((_, value), (_, reference)) in values.iter().zip(&refs) {
        let Term::Bin(reference) = reference else {
            return Err("no reference".into());
        };
        let bytes = value_codec::store(value).ok_or("no stored form")?;
        for part in [reference, &bytes] {
            expected.extend(u32::try_from(part.len())?.to_be_bytes());
            expected.extend(part);
        }
    }
    // It is in two packs when it went to disk while the first was made.
    assert_ne!(ids(&flows), Vec::<String>::new());
    for flow in &flows {
        assert!(flow.body.ends_with(&expected), "{:?}", flow.body);
    }
    Ok(())
}

/// History tells the reference that a Flow had before, and the Flow keeps its
/// value alive.
#[test]
fn a_pack_has_the_values_a_flow_referred_to_before() -> TestResult {
    let path = directory("archive-packs-before")?;
    let store = Arc::new(Store::default());
    let node = at_once(&path, &store)?;
    policy(&node, "t", text("audit"))?;
    let mut refs = Vec::new();
    for owner in ["first", "second"] {
        finish(&node, "plain", owner, 3_600_000)?;
        let of = [("id", text(owner)), ("partition_key", text("p"))];
        let told = run(&node, "FLOW.GET", &of)??;
        refs.push(field(&told, "result_ref"));
    }
    let [first, second] = refs.as_slice() else {
        return Err("no references".into());
    };
    let start = [
        ("id", text("refers")),
        ("type", text("t")),
        ("initial_state", text("work")),
        ("partition_key", text("p")),
        ("value_refs", map(&[("came", first.clone())])),
        ("retention_ttl_ms", Term::Int(1)),
        ("worker", text("w")),
        ("lease_ms", Term::Int(60_000)),
    ];
    let leased = run(&node, "FLOW.START_AND_CLAIM", &start)??;
    let done = [
        ("id", text("refers")),
        ("partition_key", text("p")),
        ("lease_token", field(&leased, "lease_token")),
        ("fencing_token", field(&leased, "fencing_token")),
        ("value_refs", map(&[("came", second.clone())])),
    ];
    run(&node, "FLOW.COMPLETE", &done)??;
    until_packed(&node, "audit", 1)?;
    let flows = packed(&store, "audit")?;
    assert_ne!(ids(&flows), Vec::<String>::new());
    for reference in &refs {
        let Term::Bin(reference) = reference else {
            return Err("no reference".into());
        };
        let mut value = reference.clone();
        value.extend(b"\0\0\0\x0fwhat came of it");
        for flow in &flows {
            let parts = flow.body.windows(value.len());
            assert_eq!(parts.filter(|part| *part == value).count(), 1);
        }
    }
    Ok(())
}

/// Every shard's Flows of a class go into one pack.
#[test]
fn a_pack_is_of_every_shard() -> TestResult {
    let path = directory("archive-packs-shards")?;
    let store = Arc::new(Store::default());
    waiting(&path, &store, &["first"])?;
    store.hold(Some(".fpk"));
    let node = at_once(&path, &store)?;
    assert!(store.holds());
    for partition in 0..8 {
        let name = format!("q{partition}");
        let retention = ("retention_ttl_ms", Term::Int(1));
        finish_in(&node, "t", (&name, &name), &[retention])?;
    }
    // Each is on disk: one that goes there while it is packed is packed again.
    until_on_disk(&node, 9)?;
    store.hold(None);
    let told = until_packed(&node, "audit", 9)?;
    assert_eq!(count(&told, "audit", "packs")?, 2);
    assert_eq!(count(&told, "audit", "flows")?, 9);
    let mut partitions: Vec<_> = packed(&store, "audit")?
        .into_iter()
        .map(|flow| flow.partition)
        .collect();
    partitions.sort();
    let expected = ["p", "q0", "q1", "q2", "q3", "q4", "q5", "q6", "q7"];
    assert_eq!(partitions, expected.map(|name| name.as_bytes().to_vec()));
    Ok(())
}

#[test]
fn the_node_knows_its_packs_after_a_start_and_a_snapshot() -> TestResult {
    let path = directory("archive-packs-start")?;
    let store = Arc::new(Store::default());
    waiting(&path, &store, &["a", "b"])?;
    let node = at_once(&path, &store)?;
    let told = until_packed(&node, "audit", 2)?;
    drop(node);
    let node = archiving(&path, &store)?;
    assert_eq!(class(&status(&node)?, "audit"), class(&told, "audit"));
    node.snapshot()?;
    drop(node);
    let node = archiving(&path, &store)?;
    assert_eq!(class(&status(&node)?, "audit"), class(&told, "audit"));
    assert!(!has(&node, "a")?);
    Ok(())
}

/// The class of what waits is not in the node's settings any more.
#[test]
fn flows_of_a_class_the_node_lost_wait() -> TestResult {
    let path = directory("archive-packs-classes")?;
    let store = Arc::new(Store::default());
    waiting(&path, &store, &["a"])?;
    store.open_again();
    let mut node = open(&path, 2)?;
    node.archive_to(ArchiveConfig {
        classes: vec!["cold".to_owned()],
        max_wait: Duration::from_millis(1),
        ..archive(&store)
    })?;
    policy(&node, "u", text("cold"))?;
    finish(&node, "u", "b", 1)?;
    until_packed(&node, "cold", 1)?;
    let told = until(&node, |told| Ok(class(told, "audit").is_some()))?;
    assert_eq!(count(&told, "audit", "waiting")?, 1);
    assert_eq!(count(&told, "audit", "packs")?, 0);
    assert!(has(&node, "a")?);
    Ok(())
}
