//! ACL users on the node (ADR-030): `ACL SETUSER` keeps a user on shard 0,
//! which every connection reads; passwords are hashed in Elixir's format,
//! and a hash Elixir made checks here; users survive a restart; `default`
//! cannot be removed.

use wf_application::authorization::AccessService;
use wf_application::commands::flow::Term;
use wf_application::commands::queue::ServiceError;
use wf_node::composition::QueueNode;

use super::{TestResult, call, directory, open};

/// `secret` hashed as Elixir's `Acl.Password.hash/1` hashes it, with a
/// fixed salt (Python's `hashlib.pbkdf2_hmac`).
const ELIXIR_HASH: &str =
    "pbkdf2-sha256$100000$c2l4dGVlbi1ieXRlLXNsdA$fxk2fKeocsXW_CmmKqzl-2bDFDvSwWiDxV84Vk5cs5A";

fn acl(node: &QueueNode, args: &[&str]) -> TestResult<Result<Term, ServiceError>> {
    let args = args.iter().map(|arg| arg.as_bytes().to_vec()).collect();
    call(|reply| node.acl(b"default", args, reply))
}

fn authenticates(node: &QueueNode, name: &str, password: &str) -> TestResult<bool> {
    let checked = call(|reply| {
        node.authenticate(name.as_bytes(), password.as_bytes().to_vec(), reply);
    })?;
    Ok(checked?.is_some())
}

#[test]
fn a_user_set_on_the_node_authenticates_with_its_password() -> TestResult {
    let node = open(&directory("acl-set")?, 4)?;
    assert!(!node.session().auth_pending());
    let set = acl(
        &node,
        &["SETUSER", "alice", "on", ">secret", "+@flow", "~*"],
    )?;
    assert_eq!(set?, Term::text("OK"));
    assert!(node.session().auth_pending());
    assert!(authenticates(&node, "alice", "secret")?);
    assert!(!authenticates(&node, "alice", "wrong")?);
    assert!(!authenticates(&node, "bob", "secret")?);
    let alice = node.user(b"alice").ok_or("no alice")?;
    assert!(alice.allows("FLOW.CREATE") && !alice.allows("ACL.SETUSER"));
    assert!(
        alice
            .password()
            .is_some_and(|hash| hash.starts_with("pbkdf2-sha256$100000$")),
        "{alice:?}"
    );
    // A hash Elixir made checks the same password.
    let hash = format!("#{ELIXIR_HASH}");
    assert_eq!(
        acl(&node, &["SETUSER", "bob", "on", &hash, "+@all", "~*"])??,
        Term::text("OK")
    );
    assert!(authenticates(&node, "bob", "secret")?);
    // An off user does not authenticate.
    acl(&node, &["SETUSER", "bob", "off"])??;
    assert!(!authenticates(&node, "bob", "secret")?);
    Ok(())
}

#[test]
fn users_survive_a_restart() -> TestResult {
    let path = directory("acl-restart")?;
    {
        let node = open(&path, 4)?;
        acl(&node, &["SETUSER", "alice", "on", ">secret", "+@all", "~*"])??;
    }
    let node = open(&path, 4)?;
    assert!(node.session().auth_pending());
    assert!(authenticates(&node, "alice", "secret")?);
    Ok(())
}

#[test]
fn users_are_listed_removed_and_named() -> TestResult {
    let node = open(&directory("acl-list")?, 4)?;
    acl(&node, &["SETUSER", "alice", "on", ">secret", "+@all", "~*"])??;
    let users = acl(&node, &["USERS"])??;
    assert_eq!(
        users,
        Term::List(vec![Term::text("alice"), Term::text("default")])
    );
    let Term::List(lines) = acl(&node, &["LIST"])?? else {
        return Err("LIST is not a list".into());
    };
    assert_eq!(lines.len(), 2);
    assert_eq!(acl(&node, &["WHOAMI"])??, Term::text("default"));
    assert_ne!(acl(&node, &["GETUSER", "alice"])??, Term::Nil);
    assert_eq!(acl(&node, &["GETUSER", "nobody"])??, Term::Nil);
    assert_eq!(acl(&node, &["DELUSER", "alice"])??, Term::int(1));
    assert_eq!(node.user(b"alice"), None);
    assert!(!node.session().auth_pending());
    assert!(acl(&node, &["DELUSER", "default"])?.is_err());
    // A rule the node cannot keep is refused whole.
    let refused = acl(&node, &["SETUSER", "carol", "on", "~flow:*"])?;
    assert!(refused.is_err(), "{refused:?}");
    assert_eq!(node.user(b"carol"), None);
    Ok(())
}

#[test]
fn a_user_without_a_password_signs_in_with_any() -> TestResult {
    // Elixir's `nopass`: a password-less user signs in with any password;
    // an unknown or off user with none.
    let node = open(&directory("acl-nopass")?, 4)?;
    assert!(authenticates(&node, "default", "anything")?);
    acl(&node, &["SETUSER", "carol", "on", "nopass", "+@all", "~*"])??;
    assert!(authenticates(&node, "carol", "")?);
    acl(&node, &["SETUSER", "carol", "off"])??;
    assert!(!authenticates(&node, "carol", "anything")?);
    assert!(!authenticates(&node, "nobody", "anything")?);
    Ok(())
}
