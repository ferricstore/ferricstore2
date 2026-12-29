//! Temporary logins (ADR-062): a user issues one for a worker, with rights
//! of its own only, renews it, lists it and revokes it; the node keeps it
//! as a user of its own, and never past its issuer.

use std::path::Path;

use wf_application::authorization::{AccessService, Session, User};
use wf_application::commands::flow::Term;
use wf_application::commands::queue::ServiceError;
use wf_node::composition::QueueNode;

use super::{TestResult, call, directory, open};

/// Runs `ACL <words>` as `caller`.
fn acl(node: &QueueNode, caller: &str, words: &str) -> TestResult<Result<Term, ServiceError>> {
    let args = words
        .split(' ')
        .map(|word| word.as_bytes().to_vec())
        .collect();
    call(|reply| node.acl(caller.as_bytes(), args, reply))
}

fn sign_in(node: &QueueNode, name: &str, password: &str) -> TestResult<Option<Session>> {
    Ok(call(|reply| {
        node.authenticate(name.as_bytes(), password.as_bytes().to_vec(), reply);
    })??)
}

/// A login as `ACL ISSUE` tells it.
struct Told {
    name: String,
    password: String,
    ends: i64,
}

fn text(term: &Term, field: &[u8]) -> TestResult<String> {
    match term.get(field) {
        Some(Term::Bin(bytes)) => Ok(String::from_utf8(bytes.clone())?),
        other => Err(format!("{} is {other:?}", String::from_utf8_lossy(field)).into()),
    }
}

fn ends(term: &Term) -> TestResult<i64> {
    match term.get(b"expires_at_ms") {
        Some(Term::Int(at)) => Ok(*at),
        other => Err(format!("expires_at_ms is {other:?}").into()),
    }
}

fn issue(node: &QueueNode, caller: &str, words: &str) -> TestResult<Told> {
    let told = acl(node, caller, &format!("ISSUE {words}"))??;
    Ok(Told {
        name: text(&told, b"username")?,
        password: text(&told, b"password")?,
        ends: ends(&told)?,
    })
}

const WORKER: &str = "TTL 600 NAME mailer TYPE mail ~acme:* +@worker";

/// A node with `scaler`, who may issue.
fn with_scaler(path: &Path) -> TestResult<QueueNode> {
    let node = open(path, 4)?;
    acl(
        &node,
        "default",
        "SETUSER scaler on >secret ~acme:* +@worker +acl|issue",
    )??;
    Ok(node)
}

fn names(node: &QueueNode, caller: &str, words: &str) -> TestResult<Vec<String>> {
    match acl(node, caller, words)?? {
        Term::List(rows) => rows.iter().map(|row| text(row, b"username")).collect(),
        other => Err(format!("{other:?}").into()),
    }
}

/// Whether an answer is a refusal of this kind.
fn refused(answer: &Result<Term, ServiceError>, kind: &str) -> bool {
    match answer {
        Err(ServiceError::NoPerm(text)) => kind == "NOPERM" && text.starts_with(kind),
        Err(error) => error.to_string().starts_with(kind),
        Ok(_) => false,
    }
}

#[test]
fn a_login_is_issued_used_renewed_listed_and_revoked() -> TestResult {
    let node = with_scaler(&directory("issued")?)?;
    let one = issue(&node, "scaler", WORKER)?;
    assert!(one.name.starts_with("mailer."), "{}", one.name);
    let plain = |text: &str| {
        text.bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
    };
    assert!(plain(&one.name) && plain(&one.password), "fit in a URL");
    assert!(one.password.len() >= 43, "256 bits");
    let two = issue(&node, "scaler", WORKER)?;
    assert!(one.name != two.name && one.password != two.password);

    let session = sign_in(&node, &one.name, &one.password)?.ok_or("no sign-in")?;
    assert_eq!(node.check(&session, "FLOW.CLAIM_DUE"), Ok(()));
    assert!(node.check(&session, "FLOW.QUERY").is_err());
    assert!(node.check(&session, "ACL.ISSUE").is_err());
    assert!(sign_in(&node, &one.name, &two.password)?.is_none());
    assert!(sign_in(&node, &one.name, "")?.is_none());

    let renewed = acl(&node, "scaler", &format!("RENEW {} TTL 6000", one.name))??;
    assert!(ends(&renewed)? > one.ends + 5_000_000);
    assert_eq!(text(&renewed, b"username")?, one.name);
    assert_eq!(renewed.get(b"password"), None);

    let mut listed = names(&node, "scaler", "ISSUED")?;
    listed.sort();
    let mut both = vec![one.name.clone(), two.name.clone()];
    both.sort();
    assert_eq!(listed, both);
    let rows = acl(&node, "scaler", "ISSUED")??;
    let shown = format!("{rows:?}");
    assert!(!shown.contains("sha256"), "no digest: {shown}");
    let Term::List(rows) = rows else {
        return Err("no list".into());
    };
    let row = rows.first().ok_or("no row")?;
    assert_eq!(text(row, b"issuer")?, "scaler");
    assert_eq!(text(row, b"rules")?, "type mail ~acme:* +@worker");

    // They are no users.
    assert_eq!(
        acl(&node, "default", "USERS")??,
        Term::List(vec![Term::text("default"), Term::text("scaler")])
    );

    let gone = acl(&node, "scaler", &format!("REVOKE {} nobody", one.name))??;
    assert_eq!(gone, Term::int(1));
    assert!(sign_in(&node, &one.name, &one.password)?.is_none());
    let mut session = session;
    assert!(!node.current(&mut session));
    assert_eq!(acl(&node, "scaler", "REVOKE ALL")??, Term::int(1));
    assert_eq!(names(&node, "scaler", "ISSUED")?.len(), 0);
    Ok(())
}

/// The issuer is held to its own rights by the node, not by who asks.
#[test]
fn an_issuer_is_refused_what_it_does_not_have() -> TestResult {
    let node = with_scaler(&directory("issued-more")?)?;
    for words in [
        "ISSUE TTL 60 ~* +@worker",
        "ISSUE TTL 60 ~beta:* +@worker",
        "ISSUE TTL 60 ~acme:* +flow.query",
        "ISSUE TTL 60 ~acme:* +@flow",
    ] {
        let answer = acl(&node, "scaler", words)?;
        assert!(refused(&answer, "NOPERM"), "{words}: {answer:?}");
    }
    for words in [
        "ISSUE TTL 60 ~acme:* +acl|issue",
        "ISSUE TTL 60 ~acme:* +acl|setuser",
        "ISSUE TTL 60 ~acme:* +@worker on",
        "ISSUE ~acme:* +@worker",
        "ISSUE TTL 60",
        "ISSUE",
        "RENEW",
        "RENEW a TTL",
        "RENEW a TTL 0",
        "RENEW a 60 TTL",
        "REVOKE",
        "REVOKE ALL BY",
        "ISSUED BY",
        "ISSUED nobody",
    ] {
        let answer = acl(&node, "default", words)?;
        assert!(refused(&answer, "ERR"), "{words}: {answer:?}");
    }
    // Who has no right to issue, is off or does not exist issues nothing.
    acl(&node, "default", "SETUSER plain on nopass ~* +@worker")??;
    for caller in ["plain", "nobody"] {
        let answer = acl(&node, caller, "ISSUE TTL 60 ~acme:* +@worker")?;
        assert!(refused(&answer, "NOPERM"), "{caller}: {answer:?}");
    }
    acl(&node, "default", "SETUSER scaler off")??;
    let answer = acl(&node, "scaler", "ISSUE TTL 60 ~acme:* +@worker")?;
    assert!(refused(&answer, "NOPERM"), "{answer:?}");
    assert_eq!(names(&node, "default", "ISSUED ALL")?.len(), 0);
    Ok(())
}

/// A login makes no other, not by a call that skipped the first check.
#[test]
fn a_login_cannot_issue_or_renew_itself() -> TestResult {
    let node = with_scaler(&directory("issued-self")?)?;
    let one = issue(&node, "scaler", WORKER)?;
    for words in [
        "ISSUE TTL 60 ~acme:* +@worker".to_owned(),
        format!("RENEW {} TTL 6000", one.name),
        format!("REVOKE {}", one.name),
        "REVOKE ALL".to_owned(),
        "ISSUED".to_owned(),
    ] {
        let answer = acl(&node, &one.name, &words)?;
        assert!(refused(&answer, "NOPERM"), "{words}: {answer:?}");
    }
    // Nor is it changed as a user is.
    let answer = acl(&node, "default", &format!("SETUSER {} +@all", one.name))?;
    assert!(refused(&answer, "ERR"), "{answer:?}");
    // The words of a kept login are no rules.
    for word in ["issuedby:bYQ", "type:bbWFpbA"] {
        let answer = acl(&node, "default", &format!("SETUSER other on {word}"))?;
        assert!(refused(&answer, "ERR"), "{answer:?}");
    }
    Ok(())
}

/// What another user issued takes the right over users.
#[test]
fn another_s_logins_need_the_right_over_users() -> TestResult {
    let node = with_scaler(&directory("issued-others")?)?;
    acl(
        &node,
        "default",
        "SETUSER second on nopass ~acme:* +@worker +acl|issue",
    )??;
    let one = issue(&node, "scaler", WORKER)?;
    for words in [
        format!("RENEW {} TTL 6000", one.name),
        format!("REVOKE {}", one.name),
        "REVOKE ALL BY scaler".to_owned(),
        "ISSUED BY scaler".to_owned(),
        "ISSUED ALL".to_owned(),
    ] {
        let answer = acl(&node, "second", &words)?;
        assert!(refused(&answer, "NOPERM"), "{words}: {answer:?}");
    }
    assert_eq!(names(&node, "second", "ISSUED")?.len(), 0);
    assert_eq!(acl(&node, "second", "REVOKE ALL")??, Term::int(0));
    assert!(sign_in(&node, &one.name, &one.password)?.is_some());

    assert_eq!(names(&node, "default", "ISSUED ALL")?.len(), 1);
    assert_eq!(names(&node, "default", "ISSUED BY scaler")?.len(), 1);
    acl(&node, "default", &format!("RENEW {} TTL 60", one.name))??;
    assert_eq!(
        acl(&node, "default", "REVOKE ALL BY scaler")??,
        Term::int(1)
    );
    assert!(sign_in(&node, &one.name, &one.password)?.is_none());
    Ok(())
}

/// A deleted issuer takes its logins with it, for good.
#[test]
fn a_deleted_issuer_takes_its_logins_with_it() -> TestResult {
    let path = directory("issued-deleted")?;
    let node = with_scaler(&path)?;
    let one = issue(&node, "scaler", WORKER)?;
    let own = issue(&node, "default", "TTL 600 ~acme:* +@worker")?;
    assert_eq!(acl(&node, "default", "DELUSER scaler")??, Term::int(1));
    assert!(sign_in(&node, &one.name, &one.password)?.is_none());
    // One of the same name later is another user.
    acl(
        &node,
        "default",
        "SETUSER scaler on >secret ~acme:* +@worker +acl|issue",
    )??;
    assert!(sign_in(&node, &one.name, &one.password)?.is_none());
    assert_eq!(node.user(one.name.as_bytes()), None);
    // A login is removed as a user is.
    assert!(sign_in(&node, &own.name, &own.password)?.is_some());
    let words = format!("DELUSER {}", own.name);
    assert_eq!(acl(&node, "default", &words)??, Term::int(1));
    assert!(sign_in(&node, &own.name, &own.password)?.is_none());
    drop(node);
    let node = open(&path, 4)?;
    assert!(sign_in(&node, &one.name, &one.password)?.is_none());
    assert_eq!(names(&node, "default", "ISSUED ALL")?.len(), 0);
    Ok(())
}

/// Logins outlive a restart, are never written to `acl.conf`, and a load
/// leaves those whose issuer the file has.
#[test]
fn a_login_outlives_a_restart_and_a_load_of_the_users() -> TestResult {
    let path = directory("issued-kept")?;
    let one = {
        let node = with_scaler(&path)?;
        let one = issue(&node, "scaler", WORKER)?;
        acl(&node, "default", "SAVE")??;
        node.snapshot()?;
        one
    };
    let node = open(&path, 4)?;
    assert!(sign_in(&node, &one.name, &one.password)?.is_some());
    let later = issue(&node, "scaler", WORKER)?;
    let saved = std::fs::read_to_string(path.join("acl.conf"))?;
    assert!(!saved.contains("mailer"), "{saved}");
    acl(&node, "default", "SETUSER added on nopass ~* +@all")??;
    let dropped = issue(&node, "added", WORKER)?;
    acl(&node, "default", "LOAD")??;
    assert_eq!(node.user(b"added"), None);
    for kept in [&one, &later] {
        assert!(sign_in(&node, &kept.name, &kept.password)?.is_some());
    }
    assert!(sign_in(&node, &dropped.name, &dropped.password)?.is_none());
    assert_eq!(node.user(dropped.name.as_bytes()), None);
    // A line of a login is not loaded.
    let login = node.user(one.name.as_bytes()).ok_or("no login")?;
    let line = String::from_utf8(login.encode())?;
    std::fs::write(
        path.join("acl.conf"),
        format!("user default on nopass ~* &* +@all\nuser forged {line}\n"),
    )?;
    let answer = acl(&node, "default", "LOAD")?;
    assert!(refused(&answer, "ERR"), "{answer:?}");
    assert!(node.user(b"scaler").is_some());
    Ok(())
}

/// The right to issue is taken from who has every right, and is not one
/// for `default` to be named with: an older member that could not read it
/// would leave `default` open.
#[test]
fn the_right_to_issue_is_given_and_taken() -> TestResult {
    let node = open(&directory("issued-right")?, 4)?;
    issue(&node, "default", "TTL 60 ~acme:* +@worker")?;
    acl(
        &node,
        "default",
        "SETUSER boss on nopass ~* +@all -acl|issue",
    )??;
    let answer = acl(&node, "boss", "ISSUE TTL 60 ~acme:* +@worker")?;
    assert!(refused(&answer, "NOPERM"), "{answer:?}");
    let boss: User = node.user(b"boss").ok_or("no boss")?;
    assert!(boss.allows("ACL.SETUSER") && !boss.allows("ACL.ISSUE"));
    for rule in ["+acl|issue", "-acl|issue"] {
        let answer = acl(&node, "default", &format!("SETUSER default {rule}"))?;
        assert!(refused(&answer, "ERR"), "{answer:?}");
    }
    Ok(())
}
