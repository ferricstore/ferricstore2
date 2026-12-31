//! What does not come back, and what is said of it.

use std::sync::Arc;

use wf_application::authorization::AccessService;
use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::ServiceError;
use wf_node::composition::{Guard, KeepFree, QueueNodeConfig};

use super::super::super::issued::acl;
use super::super::super::open_with;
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
    let told = restore(&node, "a", &[("to_ms", Term::Int(at + 86_400_000))])??;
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
