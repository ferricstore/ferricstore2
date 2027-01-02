//! What does not come back, and what is said of it.

use std::sync::Arc;

use wf_application::authorization::AccessService;
use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::ServiceError;
use wf_node::composition::{Guard, KeepFree, QueueNodeConfig};

use super::super::super::issued::acl;
use super::super::super::open_with;
use super::super::packs::failing::damage;
use super::super::{open, says};
use super::*;

/// The time Flow `a` of an answer finished.
fn finished(told: &Term) -> Term {
    field(told, "updated_at_ms")
}

#[test]
fn what_is_here_or_nowhere_does_not_come_back() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-restore-none")?;
    let node = packed(&path, &store, &["a"])?;
    let Term::Int(at) = finished(&archived(&node, "a", &[])?) else {
        return Err("no time".into());
    };
    assert_eq!(says(restore(&node, "none", &[])?), "ERR flow not found");
    let later = [("from_ms", Term::Int(at + 1))];
    assert_eq!(says(restore(&node, "a", &later)?), "ERR flow not found");
    assert!(!has(&node, "a")?);
    let stays = [("retention_ttl_ms", Term::Int(3_600_000))];
    restore(&node, "a", &stays)??;
    let said = says(restore(&node, "a", &stays)?);
    assert_eq!(said, "ERR flow already exists");
    drop(node);

    let node = open(&path, 2)?;
    let said = "ERR this node has no archive: FERRICSTORE_ARCHIVE_URL and \
                FERRICSTORE_ARCHIVE_CLASSES set one";
    assert_eq!(says(restore(&node, "a", &[])?), said);
    Ok(())
}

/// The last run is meant when no time is said, and nobody can tell which that is.
#[test]
fn one_that_may_not_be_the_last_needs_its_time() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-restore-later")?;
    let node = packed(&path, &store, &["a"])?;
    let first = archived(&node, "a", &[])?;
    let before = store.names();
    finish(&node, "t", "b", 1)?;
    until_packed(&node, "audit", 2)?;
    drop(node);
    let names = store.names();
    let index = names
        .iter()
        .find(|name| name.contains("/index/") && !before.contains(name))
        .ok_or("no later index")?;
    store.turn(index, |bytes| Some(vec![0; bytes.len()]));
    let node = at_once(&path, &store)?;
    let said = says(restore(&node, "a", &[])?);
    assert!(
        said.starts_with("ERR a later Flow of the id may be in a pack that cannot be read, ")
            && said.ends_with("; TO says which one is meant"),
        "{said}"
    );
    assert!(!has(&node, "a")?);
    // A time that leaves that pack out, and one that does not.
    let Term::Int(at) = finished(&first) else {
        return Err(format!("{first:?}").into());
    };
    let early = [("to_ms", Term::Int(at))];
    assert_eq!(archived(&node, "a", &early)?, first);
    let late = [
        ("to_ms", Term::Int(at + 86_400_000)),
        ("retention_ttl_ms", Term::Int(3_600_000)),
    ];
    let told = restore(&node, "a", &late)??;
    assert_eq!(pack(&told), pack(&first));
    let Term::List(unreadable) = field(&field(&told, "archive"), "unreadable") else {
        return Err(format!("{told:?}").into());
    };
    assert_eq!(unreadable.len(), 1);
    assert!(has(&node, "a")?);
    Ok(())
}

/// What starts a Flow is refused then, and this is one more Flow.
#[test]
fn a_node_that_is_short_of_disk_takes_none_back() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-restore-short")?;
    drop(packed(&path, &store, &["a"])?);
    store.open_again();
    let mut node = open_with(
        &path,
        QueueNodeConfig {
            shards: 2,
            schedule_poll: None,
            guard: Guard {
                memory: None,
                disk: KeepFree::Bytes(u64::MAX >> 1),
            },
            ..QueueNodeConfig::default()
        },
    )?;
    node.archive_to(archive(&store))?;
    assert_eq!(restore(&node, "a", &[])?, Err(ServiceError::Busy));
    // To read it takes no room.
    assert_eq!(field(&archived(&node, "a", &[])?, "id"), text("a"));
    Ok(())
}

/// It is one more Flow of its type, so who may not make one gets none back.
#[test]
fn a_login_of_some_types_restores_only_those() -> TestResult {
    let path = directory("archive-restore-types")?;
    let store = Arc::new(Store::default());
    let node = at_once(&path, &store)?;
    for flow_type in ["t", "u"] {
        policy(&node, flow_type, text("audit"))?;
        finish(&node, flow_type, &format!("of-{flow_type}"), 1)?;
    }
    until_packed(&node, "audit", 2)?;
    acl(&node, "default", "SETUSER lead on >secret ~p +@all")??;
    let restore = |rules: &str, id: &str| -> TestResult<Result<Term, String>> {
        let issued = acl(&node, "lead", &format!("ISSUE TTL 600 TYPE t ~p {rules}"))??;
        let (Term::Bin(name), Term::Bin(password)) =
            (field(&issued, "username"), field(&issued, "password"))
        else {
            return Err(format!("{issued:?}").into());
        };
        let session = call(|reply| node.authenticate(&name, password, reply))??;
        let session = session.ok_or("no sign-in")?;
        let options = map(&[
            ("id", text(id)),
            ("partition_key", text("p")),
            ("retention_ttl_ms", Term::Int(3_600_000)),
        ]);
        let mut command = flow::parse("FLOW.ARCHIVE.RESTORE", &options)?;
        if let Err(error) = node.check(&session, "FLOW.ARCHIVE.RESTORE") {
            return Ok(Err(format!("{error:?}")));
        }
        if let Err(error) = node.check_flow(&session, "FLOW.ARCHIVE.RESTORE", &mut command) {
            return Ok(Err(format!("{error:?}")));
        }
        let answer = call(|reply| node.execute(command, reply))?;
        Ok(answer.map_err(|error| error.to_string()))
    };
    assert!(restore("+flow.get", "of-t")?.is_err());
    let refused = "NOPERM this user may not act on a Flow that is not of its types";
    assert_eq!(restore("+flow.create", "of-u")?, Err(refused.to_owned()));
    assert!(!has(&node, "of-u")? && !has(&node, "of-t")?);
    let told = restore("+flow.create", "of-t")??;
    assert_eq!(field(&told, "id"), text("of-t"));
    Ok(())
}

/// The Flow of the id that had the value is another one, and its file is
/// damaged: nobody can tell whether the pack has what it has.
#[test]
fn a_value_that_cannot_be_read_is_not_taken_from_the_pack() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-restore-unread")?;
    let node = archiving(&path, &store)?;
    policy(&node, "t", text("audit"))?;
    let short = ("retention_ttl_ms", Term::Int(1));
    finish_in(
        &node,
        "t",
        ("p", "other"),
        &[("payload", text("the first")), short.clone()],
    )?;
    let of = [("id", text("other")), ("partition_key", text("p"))];
    let reference = field(&run(&node, "FLOW.GET", &of)??, "payload_ref");
    let refs = ("value_refs", map(&[("came", reference.clone())]));
    finish_in(&node, "t", ("p", "a"), &[refs, short])?;
    until_on_disk(&node, 2)?;
    drop(node);
    let node = at_once(&path, &store)?;
    until_packed(&node, "audit", 2)?;
    let stays = [("retention_ttl_ms", Term::Int(3_600_000))];
    let later = [("payload", text("the-second-one")), stays[0].clone()];
    finish_in(&node, "u", ("p", "other"), &later)?;
    drop(node);
    damage(&path, b"the-second-one")?;

    let node = at_once(&path, &store)?;
    let Term::Bin(named) = &reference else {
        return Err(format!("{reference:?}").into());
    };
    assert_eq!(
        says(restore(&node, "a", &stays)?),
        format!(
            "ERR the Flow refers to {}, which cannot be read here",
            String::from_utf8_lossy(named)
        )
    );
    assert!(!has(&node, "a")?);
    Ok(())
}

/// What a reference named before is not told in place of what cannot be read.
#[test]
fn a_value_that_cannot_be_read_is_not_an_earlier_one() -> TestResult {
    let path = directory("archive-restore-earlier")?;
    let node = open(&path, 2)?;
    let short = ("retention_ttl_ms", Term::Int(2_000));
    let long = ("retention_ttl_ms", Term::Int(3_600_000));
    finish_in(
        &node,
        "u",
        ("p", "other"),
        &[("payload", text("the first")), short],
    )?;
    let of = [("id", text("other")), ("partition_key", text("p"))];
    let reference = field(&run(&node, "FLOW.GET", &of)??, "payload_ref");
    let refs = ("value_refs", map(&[("came", reference.clone())]));
    finish_in(&node, "u", ("p", "a"), &[refs, long.clone()])?;
    while has(&node, "other")? {
        run(&node, "FLOW.RETENTION_CLEANUP", &[])??;
        std::thread::sleep(Duration::from_millis(5));
    }
    // One and more of them are read in two ways.
    let told = |node: &QueueNode| -> TestResult<Vec<Term>> {
        let mut told = Vec::new();
        for many in 1..=3 {
            let refs = Term::List(vec![reference.clone(); many]);
            let Term::List(values) = run(node, "FLOW.VALUE.MGET", &[("refs", refs)])?? else {
                return Err("no list".into());
            };
            assert_eq!(values.len(), many);
            told.extend(values);
        }
        told.dedup();
        Ok(told)
    };
    assert_eq!(told(&node)?, [text("the first")]);
    let later = [("payload", text("the-second-one")), long];
    finish_in(&node, "u", ("p", "other"), &later)?;
    assert_eq!(told(&node)?, [text("the-second-one")]);
    drop(node);
    damage(&path, b"the-second-one")?;
    let node = open(&path, 2)?;
    assert_eq!(told(&node)?, [Term::Nil]);
    Ok(())
}

/// It was there, and to bring back the one before it as the last would be a
/// surprise.
#[test]
fn one_whose_last_run_was_deleted_needs_its_time() -> TestResult {
    let store = Arc::new(Store::default());
    let path = directory("archive-restore-deleted")?;
    let node = packed(&path, &store, &["a"])?;
    let first = archived(&node, "a", &[])?;
    let before = store.names();
    drop(node);
    let node = packed_too(&path, &store, &["a"], 2)?;
    let Term::Bin(last) = pack(&archived(&node, "a", &[])?) else {
        return Err("no pack".into());
    };
    let names = store.names();
    let flows = names
        .iter()
        .find(|name| name.contains("/flows/") && !before.contains(name))
        .ok_or("no later pack")?;
    store.turn(flows, |_| None);
    assert_eq!(
        says(restore(&node, "a", &[])?),
        format!(
            "ERR a later Flow of the id was in {} and is deleted; TO says which one is meant",
            String::from_utf8(last)?
        )
    );
    assert!(!has(&node, "a")?);
    let early = [("to_ms", finished(&first))];
    let told = restore(&node, "a", &early)??;
    assert_eq!(pack(&told), pack(&first));
    Ok(())
}
