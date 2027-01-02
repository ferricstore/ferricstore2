//! `FLOW.ARCHIVE.GET` and `FLOW.ARCHIVE.LIST`: what a pack has is told as the
//! node told it, on any member.

mod failing;
pub(super) mod list;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use wf_application::authorization::AccessService;
use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::{QueueService, ServiceError};
use wf_consensus::group::NEWEST;
use wf_node::composition::{ArchiveConfig, QueueNode};

use super::super::call;
use super::super::issued::acl;
use super::super::replica::{MEMBERS, open_with, peers, serving};
use super::aside::has;
use super::packs::{until_on_disk, until_packed};
use super::{
    Store, TestResult, archive, archiving, at_once, directory, field, finish, finish_in, map, open,
    policy, run, says, text,
};

/// What `FLOW.ARCHIVE.GET` tells of Flow `id` of partition `p`.
pub(super) fn archived(node: &QueueNode, id: &str, more: &[(&str, Term)]) -> TestResult<Term> {
    let mut get = vec![("id", text(id)), ("partition_key", text("p"))];
    get.extend_from_slice(more);
    Ok(run(node, "FLOW.ARCHIVE.GET", &get)??)
}

/// The fields of `flow` but those of `without`, in order.
pub(super) fn fields(flow: &Term, without: &[&str]) -> TestResult<Vec<(Vec<u8>, Term)>> {
    let Term::Map(fields) = flow else {
        return Err(format!("no Flow: {flow:?}").into());
    };
    let out = |name: &[u8]| without.iter().any(|out| out.as_bytes() == name);
    let mut fields: Vec<_> = fields.iter().filter(|(name, _)| !out(name)).collect();
    fields.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(fields.into_iter().cloned().collect())
}

/// A node that has no Flow of `ids`, each of type `t`, but in a pack.
pub(super) fn packed(path: &Path, store: &Arc<Store>, ids: &[&str]) -> TestResult<QueueNode> {
    let node = archiving(path, store)?;
    policy(&node, "t", text("audit"))?;
    drop(node);
    packed_too(path, store, ids, i64::try_from(ids.len())?)
}

/// Has Flows `ids` in packs too, which makes `flows` of them. They are on disk
/// before they are packed: one that goes there meanwhile is in two packs
/// (ADR-068, decision 7).
pub(super) fn packed_too(
    path: &Path,
    store: &Arc<Store>,
    ids: &[&str],
    flows: i64,
) -> TestResult<QueueNode> {
    let node = archiving(path, store)?;
    for id in ids {
        finish(&node, "t", id, 1)?;
    }
    until_on_disk(&node, i64::try_from(ids.len())?)?;
    drop(node);
    let node = at_once(path, store)?;
    until_packed(&node, "audit", flows)?;
    Ok(node)
}

/// The pack of an answer.
pub(super) fn pack(told: &Term) -> Term {
    field(&field(told, "archive"), "pack")
}

#[test]
fn a_flow_of_a_pack_is_told_as_it_was() -> TestResult {
    let path = directory("archive-read")?;
    let store = Arc::new(Store::default());
    let node = archiving(&path, &store)?;
    policy(&node, "t", text("audit"))?;
    let put = [
        ("value", map(&[("city", text("Haifa"))])),
        ("partition_key", text("p")),
    ];
    let reference = field(&run(&node, "FLOW.VALUE.PUT", &put)??, "ref");
    // Longer than a block of a pack, and as bytes that compress to no less.
    let mut state = 7_u32;
    let long: Vec<u8> = std::iter::repeat_with(|| {
        state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
        state.to_be_bytes()
    })
    .take(50_000)
    .flatten()
    .collect();
    let more = [
        ("value_refs", map(&[("address", reference)])),
        ("payload", Term::Bin(long.clone())),
        ("retention_ttl_ms", Term::Int(1)),
    ];
    finish_in(&node, "t", ("p", "full"), &more)?;
    finish(&node, "t", "other", 1)?;
    until_on_disk(&node, 2)?;
    let of = [("id", text("full")), ("partition_key", text("p"))];
    let mut whole = of.to_vec();
    whole.extend([("payload", Term::Bool(true)), ("values", Term::Bool(true))]);
    let before = run(&node, "FLOW.GET", &whole)??;
    let history = run(&node, "FLOW.HISTORY", &of)??;
    // What is in no pack is not told, though the node has it.
    assert_eq!(archived(&node, "full", &[])?, Term::Nil);
    drop(node);

    let node = at_once(&path, &store)?;
    until_packed(&node, "audit", 2)?;
    assert!(!has(&node, "full")?);
    let told = archived(&node, "full", &[("history", Term::Int(100))])?;
    let (now, then) = (
        fields(&told, &["archive", "history", "payload"])?,
        fields(&before, &["payload_omitted"])?,
    );
    for (now, then) in now.iter().zip(&then) {
        assert_eq!(now, then, "{}", String::from_utf8_lossy(&now.0));
    }
    assert_eq!(now.len(), then.len());
    // `FLOW.GET` tells up to 64 KiB of it.
    let same = field(&told, "payload") == Term::Bin(long);
    assert!(same, "the payload");
    assert_eq!(field(&told, "history"), history);
    let Term::Bin(pack) = pack(&told) else {
        return Err(format!("{:?}", field(&told, "archive")).into());
    };
    let expected = map(&[
        ("class", text("audit")),
        ("pack", Term::Bin(pack.clone())),
        ("unreadable", Term::List(Vec::new())),
    ]);
    assert_eq!(field(&told, "archive"), expected);
    let named = String::from_utf8(pack)?;
    assert!(store.names().iter().any(|name| name.contains(&named)));
    // No more than is asked for.
    let told = archived(&node, "full", &[("max_bytes", Term::Int(20))])?;
    assert_eq!(field(&told, "payload_omitted"), Term::Bool(true));
    assert_eq!(field(&told, "payload_size"), Term::Int(200_000));
    assert_eq!(field(&told, "result"), text("what came of it"));
    assert_eq!(field(&told, "history"), Term::Nil);
    // One that is nowhere, and one of another partition.
    assert_eq!(archived(&node, "none", &[])?, Term::Nil);
    let elsewhere = [("id", text("full")), ("partition_key", text("q"))];
    assert_eq!(run(&node, "FLOW.ARCHIVE.GET", &elsewhere)??, Term::Nil);
    Ok(())
}

/// Without a partition a Flow is in the bucket of its id, here as elsewhere.
#[test]
fn a_flow_without_a_partition_is_found_by_its_id() -> TestResult {
    let path = directory("archive-read-auto")?;
    let store = Arc::new(Store::default());
    let node = at_once(&path, &store)?;
    policy(&node, "t", text("audit"))?;
    let id = [("id", text("a"))];
    let mut create = id.to_vec();
    create.extend([
        ("type", text("t")),
        ("state", text("work")),
        ("retention_ttl_ms", Term::Int(1)),
    ]);
    run(&node, "FLOW.CREATE", &create)??;
    let mut cancel = id.to_vec();
    cancel.push(("fencing_token", Term::Int(0)));
    run(&node, "FLOW.CANCEL", &cancel)??;
    until_packed(&node, "audit", 1)?;
    assert_eq!(run(&node, "FLOW.GET", &id)??, Term::Nil);
    let told = run(&node, "FLOW.ARCHIVE.GET", &id)??;
    assert_eq!(field(&told, "state"), text("cancelled"));
    Ok(())
}

/// An id that is free again may be taken again, and archived again.
#[test]
fn the_last_flow_of_an_id_is_told_and_an_earlier_one_by_its_time() -> TestResult {
    let path = directory("archive-read-again")?;
    let store = Arc::new(Store::default());
    let node = packed(&path, &store, &["a"])?;
    let first = archived(&node, "a", &[])?;
    let Term::Int(finished) = field(&first, "updated_at_ms") else {
        return Err(format!("{first:?}").into());
    };
    std::thread::sleep(Duration::from_millis(2));
    drop(node);
    let node = packed_too(&path, &store, &["a"], 2)?;
    let last = archived(&node, "a", &[])?;
    assert_ne!(field(&last, "updated_at_ms"), Term::Int(finished));
    assert_ne!(pack(&last), pack(&first));
    let until = [("to_ms", Term::Int(finished))];
    assert_eq!(archived(&node, "a", &until)?, first);
    let after = [("from_ms", Term::Int(finished + 1))];
    assert_eq!(archived(&node, "a", &after)?, last);
    let before = [("to_ms", Term::Int(finished - 1))];
    assert_eq!(archived(&node, "a", &before)?, Term::Nil);
    Ok(())
}

/// What was read once is not read again.
#[test]
fn a_second_search_reads_only_the_flow() -> TestResult {
    let path = directory("archive-read-kept")?;
    let store = Arc::new(Store::default());
    let node = packed(&path, &store, &["a", "b"])?;
    let asked = |of: &str| -> TestResult<usize> {
        let before = store.asked();
        archived(&node, of, &[])?;
        Ok(store.asked().saturating_sub(before))
    };
    // The filter, the index and the block.
    assert_eq!(asked("a")?, 3);
    assert_eq!(asked("b")?, 1);
    assert_eq!(asked("none")?, 0);
    Ok(())
}

#[test]
fn every_member_tells_what_is_in_packs() -> TestResult {
    let path = directory("archive-read-group")?;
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
    assert_eq!(
        call(|reply| leader.finalize_upgrade(reply))?,
        Ok(Ok(NEWEST))
    );
    policy(leader, "t", text("audit"))?;
    finish(leader, "t", "a", 1)?;
    until_packed(leader, "audit", 1)?;
    let expected = archived(leader, "a", &[])?;
    assert_eq!(field(&expected, "id"), text("a"));
    for (id, node) in &nodes {
        assert_eq!(archived(node, "a", &[])?, expected, "member {id}");
        let list = run(node, "FLOW.ARCHIVE.LIST", &[("type", text("t"))])??;
        let Term::List(flows) = field(&list, "flows") else {
            return Err(format!("member {id}: {list:?}").into());
        };
        assert!(!flows.is_empty(), "member {id}");
    }
    Ok(())
}

/// Which type a Flow of a pack has, its index tells: a login of some types is
/// refused as `FLOW.GET` refuses it.
#[test]
fn a_login_of_some_types_reads_only_those() -> TestResult {
    let path = directory("archive-read-types")?;
    let store = Arc::new(Store::default());
    let node = at_once(&path, &store)?;
    for flow_type in ["t", "u"] {
        policy(&node, flow_type, text("audit"))?;
        finish(&node, flow_type, &format!("of-{flow_type}"), 1)?;
    }
    until_packed(&node, "audit", 2)?;
    acl(&node, "default", "SETUSER lead on >secret ~p +@all")??;
    let issued = acl(&node, "lead", "ISSUE TTL 600 TYPE t ~p +flow.get")??;
    let (Term::Bin(name), Term::Bin(password)) =
        (field(&issued, "username"), field(&issued, "password"))
    else {
        return Err(format!("{issued:?}").into());
    };
    let session = call(|reply| node.authenticate(&name, password, reply))??;
    let session = session.ok_or("no sign-in")?;
    let read = |id: &str| -> TestResult<Result<Term, ServiceError>> {
        let get = map(&[("id", text(id)), ("partition_key", text("p"))]);
        let mut command = flow::parse("FLOW.ARCHIVE.GET", &get)?;
        node.check_flow(&session, "FLOW.ARCHIVE.GET", &mut command)
            .map_err(|error| format!("{error:?}"))?;
        call(|reply| node.execute(command, reply))
    };
    assert_eq!(field(&read("of-t")??, "id"), text("of-t"));
    let refused = "NOPERM this user may not act on a Flow that is not of its types";
    assert_eq!(says(read("of-u")?), refused);
    assert_eq!(read("none")??, Term::Nil);
    Ok(())
}
