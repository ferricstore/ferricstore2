//! Temporary logins in a group whose leader is cut off (ADR-064).

use std::collections::BTreeMap;
use std::sync::mpsc;
use std::time::Duration;

use wf_application::authorization::{AccessService, SignedIn};
use wf_application::commands::flow::Term;
use wf_application::commands::queue::{QueueService, ServiceError};

use super::super::issued::acl;
use super::super::{TestResult, call, directory};
use super::{MEMBERS, open, peers, serving};

/// Without the others a leader does not know what they decided since: a
/// login it has may be revoked there, one it does not have may be issued. So
/// it answers nothing about them, also where nothing would change.
#[test]
fn a_leader_without_a_quorum_says_nothing_of_a_login() -> TestResult {
    let path = directory("replica-logins-cut-off")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let led = serving(&nodes, "probe")?;
    let old = nodes.remove(&led).ok_or("no leader")?;
    call(|reply| old.finalize_upgrade(reply))??.map_err(|held| format!("{held:?}"))?;
    let issued = acl(&old, "default", "ISSUE TTL 600 MAX 900 ~acme:* +@worker")??;
    let Some(Term::Bin(name)) = issued.get(b"username") else {
        return Err("no name".into());
    };
    let name = String::from_utf8(name.clone())?;
    // Nothing to do, and answered: the leader leads.
    assert_eq!(acl(&old, "default", "REVOKE nobody.1")?, Ok(Term::int(0)));
    nodes.clear();
    let user = old.user(b"default").ok_or("no default user")?;
    let caller = SignedIn::of(b"default", &user);
    let (sender, answers) = mpsc::channel();
    let asked = [
        format!("RENEW {name} TTL 1"),
        "RENEW nobody.1 TTL 1".to_owned(),
        "REVOKE nobody.1".to_owned(),
        "REVOKE ALL BY nobody".to_owned(),
        "ISSUE TTL 600 ~acme:* +@worker".to_owned(),
    ];
    for words in &asked {
        let (sender, asked) = (sender.clone(), words.clone());
        let args = words.split(' ').map(|word| word.as_bytes().to_vec());
        let reply = Box::new(move |answer| {
            let _delivered = sender.send((asked, answer));
        });
        old.acl(&caller, args.collect(), reply);
    }
    for _ in &asked {
        let (words, answer) = answers.recv_timeout(Duration::from_secs(20))?;
        assert_eq!(answer, Err(ServiceError::Reroute), "{words}");
    }
    drop(old);
    std::fs::remove_dir_all(path)?;
    Ok(())
}
