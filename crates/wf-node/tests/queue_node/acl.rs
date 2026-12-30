//! ACL users on the node (ADR-030): `ACL SETUSER` keeps a user on shard 0,
//! which every connection reads; passwords are hashed in Elixir's format,
//! and a hash Elixir made checks here; users survive a restart; `default`
//! cannot be removed.

use std::path::Path;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};
use wf_application::authorization::touched::{ActsEmit, Touched};
use wf_application::authorization::{AccessService, KeyEmit, Refusal, SignedIn};
use wf_application::commands::flow::Term;
use wf_application::commands::queue::ServiceError;

use wf_node::composition::{QueueNode, QueueNodeConfig};

use super::{TestResult, call, directory, open, open_with};

/// `secret` hashed as Elixir's `Acl.Password.hash/1` hashes it, with a
/// fixed salt (Python's `hashlib.pbkdf2_hmac`).
const ELIXIR_HASH: &str =
    "pbkdf2-sha256$100000$c2l4dGVlbi1ieXRlLXNsdA$fxk2fKeocsXW_CmmKqzl-2bDFDvSwWiDxV84Vk5cs5A";

/// A request that touches one key.
struct Key(&'static [u8]);

impl Touched for Key {
    fn keys(&self, emit: KeyEmit<'_>) -> Result<(), Refusal> {
        emit(self.0)
    }

    fn acts(&self, _: ActsEmit<'_>) -> Result<(), Refusal> {
        Ok(())
    }
}

fn acl(node: &QueueNode, args: &[&str]) -> TestResult<Result<Term, ServiceError>> {
    let args = args.iter().map(|arg| arg.as_bytes().to_vec()).collect();
    let caller = SignedIn::of(b"default", &node.user(b"default").unwrap_or_default());
    call(|reply| node.acl(&caller, args, reply))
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

/// A snapshot holds every shard's governance records together, and the users
/// are shard 0's whatever their names say. A node that lost them after a
/// restart was open to all.
#[test]
fn users_survive_a_restart_from_a_snapshot() -> TestResult {
    let path = directory("acl-snapshot")?;
    let names: Vec<String> = (0..8).map(|at| format!("user{at}")).collect();
    {
        let node = open(&path, 4)?;
        for name in &names {
            acl(&node, &["SETUSER", name, "on", ">secret", "+@all", "~*"])??;
        }
        acl(&node, &["SETUSER", "default", ">secret"])??;
        node.snapshot()?;
    }
    let node = open(&path, 4)?;
    let lost: Vec<&String> = names
        .iter()
        .filter(|name| node.user(name.as_bytes()).is_none())
        .collect();
    assert!(lost.is_empty(), "lost {lost:?}");
    assert!(node.session().auth_pending(), "the node is open to all");
    assert!(!authenticates(&node, "default", "wrong")?);
    assert!(authenticates(&node, "default", "secret")?);
    // They are changed and removed where they are.
    assert_eq!(acl(&node, &["DELUSER", "user3"])??, Term::int(1));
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
    let refused = acl(&node, &["SETUSER", "carol", "on", "&news"])?;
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

/// The text a refused `ACL` subcommand answers with.
fn refusal(node: &QueueNode, args: &[&str]) -> TestResult<String> {
    match acl(node, args)? {
        Ok(term) => Err(format!("{args:?} answered {term:?}").into()),
        Err(error) => Ok(error.to_string()),
    }
}

fn write_acl_file(path: &Path, contents: &str) -> TestResult {
    std::fs::write(path.join("acl.conf"), contents)?;
    Ok(())
}

#[test]
fn acl_save_writes_acl_conf_and_load_replaces_the_users_with_it() -> TestResult {
    // Elixir's `ACL SAVE` and `ACL LOAD`: `<data dir>/acl.conf`, a user a
    // line as `ACL LIST` shows it, comments skipped; a load is logged, so
    // it survives a restart.
    let path = directory("acl-save-load")?;
    let node = open(&path, 4)?;
    acl(
        &node,
        &["SETUSER", "alice", "on", ">secret", "+@flow", "~*"],
    )??;
    assert_eq!(acl(&node, &["SAVE"])??, Term::text("OK"));
    let saved = std::fs::read_to_string(path.join("acl.conf"))?;
    assert!(
        saved.lines().any(
            |line| line.starts_with("user alice on #pbkdf2-sha256$100000$")
                && line.contains(" ~* resetchannels ")
                && line.contains(" +flow.create ")
        ),
        "{saved}"
    );
    assert!(
        saved
            .lines()
            .any(|line| line == "user default on nopass ~* &* +@all"),
        "{saved}"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(path.join("acl.conf"))?
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "password hashes stay the owner's");
    }
    write_acl_file(
        &path,
        &format!(
            "# FerricStore ACL configuration\n# FerricStore ACL auth epoch 3\n\n\
             # FerricStore ACL user auth epoch ZGVmYXVsdA 0\nuser default on nopass ~* &* +@all\n\n\
             # FerricStore ACL user auth epoch Ym9i 2\nuser bob on #{ELIXIR_HASH} ~* +@all\n"
        ),
    )?;
    assert_eq!(acl(&node, &["LOAD"])??, Term::text("OK"));
    assert_eq!(
        node.user(b"alice"),
        None,
        "a user the file does not name goes"
    );
    assert!(authenticates(&node, "bob", "secret")?);
    drop(node);
    let node = open(&path, 4)?;
    assert!(
        authenticates(&node, "bob", "secret")?,
        "the load was logged"
    );
    assert_eq!(node.user(b"alice"), None);
    Ok(())
}

#[test]
fn acl_load_is_all_or_nothing() -> TestResult {
    // Elixir validates every line first and keeps the users on a refusal.
    let path = directory("acl-load-refused")?;
    let node = open(&path, 4)?;
    assert_eq!(
        refusal(&node, &["LOAD"])?,
        "ERR There is no ACL file to load"
    );
    acl(&node, &["SETUSER", "alice", "on", ">secret", "+@all", "~*"])??;
    for (contents, refused) in [
        (
            "user bob on nopass ~* +@all\n",
            "ERR ACL file must contain a 'default' user definition",
        ),
        (
            "user default on nopass ~* +@all\nuser bob on >secret\n",
            "ERR Invalid ACL line 2: plaintext passwords (>) are not allowed in ACL files, use #<hash>",
        ),
        (
            "user default on nopass ~* +@all\nuser default off\n",
            "ERR Invalid ACL line 2: duplicate user 'default'",
        ),
        (
            "user default on nopass ~* +@all\nmember bob\n",
            "ERR Invalid ACL line 2: expected 'user <username> <rules...>'",
        ),
    ] {
        write_acl_file(&path, contents)?;
        assert_eq!(refusal(&node, &["LOAD"])?, refused, "{contents:?}");
        assert!(
            node.user(b"alice").is_some(),
            "nothing changed: {contents:?}"
        );
    }
    Ok(())
}

#[test]
fn with_auto_save_a_change_writes_acl_conf() -> TestResult {
    // Elixir's `FERRICSTORE_ACL_AUTO_SAVE`: off by default.
    let path = directory("acl-auto-save")?;
    let node = open_with(
        &path,
        QueueNodeConfig {
            shards: 4,
            acl_auto_save: true,
            ..QueueNodeConfig::default()
        },
    )?;
    acl(&node, &["SETUSER", "carol", "on", "nopass", "+@all", "~*"])??;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let saved = std::fs::read_to_string(path.join("acl.conf")).unwrap_or_default();
        if saved.lines().any(|line| line.starts_with("user carol on")) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "no acl.conf naming carol: {saved:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    let off = directory("acl-no-auto-save")?;
    let node = open(&off, 4)?;
    acl(&node, &["SETUSER", "carol", "on", "nopass", "+@all", "~*"])??;
    std::thread::sleep(Duration::from_millis(200));
    assert!(!off.join("acl.conf").exists(), "off by default");
    Ok(())
}

#[test]
fn key_patterns_are_kept_shown_enforced_and_saved() -> TestResult {
    // ADR-030 step 3: `~`, `%R~` and `%W~` as Elixir keeps them; one that
    // is not a plain word is encoded in the file, as Elixir's formatter.
    let path = directory("acl-keys")?;
    let node = open(&path, 4)?;
    acl(
        &node,
        &[
            "SETUSER",
            "carol",
            "on",
            ">secret",
            "+@flow",
            "~p:*",
            "%R~with space",
        ],
    )??;
    let shown = "~p:* key64:read:bd2l0aCBzcGFjZQ";
    let user = acl(&node, &["GETUSER", "carol"])??;
    assert_eq!(user.get(b"keys"), Some(&Term::text(shown)));
    let session = call(|reply| node.authenticate(b"carol", b"secret".to_vec(), reply))??
        .ok_or("carol did not sign in")?;
    let check =
        |command: &str, key: &'static [u8]| node.check_touched(&session, command, &Key(key));
    assert_eq!(check("FLOW.CREATE", b"p:1"), Ok(()));
    assert!(check("FLOW.CREATE", b"q:1").is_err());
    assert_eq!(check("FLOW.GET", b"with space"), Ok(()));
    assert!(
        check("FLOW.CREATE", b"with space").is_err(),
        "%R~ grants reads only"
    );
    assert_eq!(acl(&node, &["SAVE"])??, Term::text("OK"));
    let saved = std::fs::read_to_string(path.join("acl.conf"))?;
    assert!(
        saved
            .lines()
            .any(|line| line.starts_with("user carol ") && line.contains(&format!(" {shown} "))),
        "{saved}"
    );
    let kept = node.user(b"carol");
    assert_eq!(acl(&node, &["LOAD"])??, Term::text("OK"));
    assert_eq!(node.user(b"carol"), kept, "loaded back whole");
    drop(node);
    let node = open(&path, 4)?;
    assert_eq!(node.user(b"carol"), kept, "kept across a restart");
    Ok(())
}

/// ADR-038: the native port and the HTTP listener count sign-in attempts
/// in the node's one limiter.
#[test]
fn the_node_counts_every_transport_s_sign_in_attempts_in_one_place() -> TestResult {
    let node = open(&directory("acl-attempts")?, 2)?;
    let first = node.attempts().ok_or("the node gave no limiter")?;
    let second = node.attempts().ok_or("the node gave no limiter")?;
    assert!(Arc::ptr_eq(&first, &second), "each transport got its own");
    Ok(())
}

/// A sign-in waits for a password thread with its password, and outlasts
/// a client that hangs up (review of ADR-038, F5): only so many wait, and
/// the rest are told to come back.
#[test]
fn sign_ins_that_wait_for_the_password_threads_are_bounded() -> TestResult {
    let node = open(&directory("acl-waiting")?, 2)?;
    // Eight megabytes of passwords may wait; each of these is one.
    let password = vec![b'p'; 1024 * 1024];
    let (answer, answers) = mpsc::channel();
    let sent = 40_usize;
    for index in 0..sent {
        let answer = answer.clone();
        node.authenticate(
            format!("user-{index}").as_bytes(),
            password.clone(),
            Box::new(move |checked| {
                let _sent = answer.send(checked);
            }),
        );
    }
    let (mut checked, mut refused) = (0_usize, 0_usize);
    for _ in 0..sent {
        match answers.recv_timeout(Duration::from_secs(120))? {
            Ok(None) => checked += 1,
            Ok(Some(_)) => return Err("a user nobody made signed in".into()),
            Err(ServiceError::NoAuth(text)) => {
                assert_eq!(
                    text,
                    "ERR too many authentication attempts; retry after 1000 ms"
                );
                refused += 1;
            }
            Err(other) => return Err(other.into()),
        }
    }
    // Eight waited, a few more were with the threads already.
    assert!(checked >= 8, "{checked} were checked");
    assert!(refused >= 16, "{refused} were told to come back");
    // The threads free again, the next one is checked.
    assert!(!authenticates(&node, "bob", "secret")?);
    Ok(())
}
