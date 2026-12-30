//! Temporary logins in the view (ADR-062): what they may do is what they
//! were given and what their issuer may do now.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use super::super::super::issued::Issue;
use super::super::super::pattern::{Grant, KeyPattern};
use super::super::super::touched::tests::Keys;
use super::super::super::{Credential, Refusal, Rule, Session, User, Users, secret};

use super::make_user;

type TestResult = Result<(), String>;

pub(super) const NOW: u64 = 1_000_000;
/// When a login of a minute ends.
pub(super) const END: u64 = NOW + 60_000;

/// A view with `scaler`, who may issue, and its login `mailer.1`.
pub(super) fn view(scaler: &[&str]) -> Result<Users, String> {
    let users = Users::default();
    users.put(b"scaler", Some(make_user(scaler)?));
    issue(&users, b"mailer.1")?;
    Ok(users)
}

pub(super) const SCALER: &[&str] = &["on", "~acme:*", "+@worker", "+flow.get", "+acl|issue"];

pub(super) fn issue(users: &Users, name: &[u8]) -> TestResult {
    let words = ["TTL", "60", "~acme:*", "+@worker"].map(|word| word.as_bytes().to_vec());
    let issuer = users.get(b"scaler").ok_or("no scaler")?;
    let kept = secret::digest(b"random");
    let login = Issue::read(&words)?
        .login(b"scaler", &issuer, kept, NOW)
        .map_err(|refusal| format!("{refusal:?}"))?;
    users.put(name, Some(login));
    Ok(())
}

pub(super) fn sign_in(users: &Users, now_ms: u64) -> Result<Session, String> {
    match users.credential(b"mailer.1", now_ms) {
        Credential::Digest(kept, session) if secret::matches(&kept, b"random") => Ok(session),
        other => Err(format!("no sign-in: {other:?}")),
    }
}

pub(super) fn change(users: &Users, name: &[u8], rules: &[Rule]) -> TestResult {
    let mut user = users.get(name).ok_or("no such user")?;
    user.apply(rules)?;
    users.put(name, Some(user));
    Ok(())
}

fn refused(asked: &Result<(), Refusal>) -> bool {
    matches!(asked, Err(Refusal::NoPerm(_)))
}

/// A right taken from the issuer is gone from its logins: for the connection
/// that is open, before and after it looked the users up again.
#[test]
fn a_login_loses_what_its_issuer_loses() -> TestResult {
    let users = view(SCALER)?;
    let mut session = sign_in(&users, NOW)?;
    let claim = |session: &Session| users.check(session, "FLOW.CLAIM_DUE", NOW);
    let keys = |session: &Session, key: &[u8]| {
        users.check_touched(session, "FLOW.CLAIM_DUE", &Keys(&[key]))
    };
    assert_eq!(claim(&session), Ok(()));
    assert_eq!(keys(&session, b"acme:1"), Ok(()));
    assert!(
        refused(&users.check(&session, "FLOW.HISTORY", NOW)),
        "not given"
    );

    change(
        &users,
        b"scaler",
        &[Rule::RemoveCommand("FLOW.CLAIM_DUE".to_owned())],
    )?;
    assert!(refused(&claim(&session)), "before it looked");
    assert!(users.current(&mut session));
    assert!(refused(&claim(&session)), "after it looked");
    assert_eq!(users.check(&session, "FLOW.COMPLETE", NOW), Ok(()));

    change(&users, b"scaler", &[Rule::ResetKeys])?;
    assert!(refused(&keys(&session, b"acme:1")));
    assert!(users.current(&mut session));
    assert!(refused(&keys(&session, b"acme:1")));
    // More for the issuer is no more for the login.
    change(&users, b"scaler", &[Rule::AllKeys, Rule::AllCommands])?;
    assert!(users.current(&mut session));
    assert_eq!(keys(&session, b"acme:1"), Ok(()));
    assert!(refused(&keys(&session, b"beta:1")));
    assert!(refused(&users.check(&session, "FLOW.HISTORY", NOW)));
    Ok(())
}

/// An issuer that is off, gone or expired has no login that works.
#[test]
fn a_login_ends_with_its_issuer() -> TestResult {
    for ended in [
        vec![Rule::Off],
        vec![Rule::ExpireAt(NOW)],
        vec![Rule::Reset],
    ] {
        let users = view(SCALER)?;
        let mut session = sign_in(&users, NOW)?;
        change(&users, b"scaler", &ended)?;
        assert!(refused(&users.check(&session, "FLOW.CLAIM_DUE", NOW)));
        assert!(!users.current_with_clock(&mut session, || NOW), "{ended:?}");
        assert_eq!(users.credential(b"mailer.1", NOW), Credential::Refused);
    }
    let users = view(SCALER)?;
    let mut session = sign_in(&users, NOW)?;
    users.put(b"scaler", None);
    assert!(refused(&users.check(&session, "FLOW.CLAIM_DUE", NOW)));
    assert!(!users.current(&mut session));
    assert_eq!(users.credential(b"mailer.1", NOW), Credential::Refused);
    Ok(())
}

/// The issuer's new password is no reason to stop its workers.
#[test]
fn a_login_outlives_its_issuer_s_password() -> TestResult {
    let users = view(SCALER)?;
    let mut session = sign_in(&users, NOW)?;
    change(
        &users,
        b"scaler",
        &[Rule::Hash("pbkdf2-sha256$1$a$b".to_owned())],
    )?;
    assert!(users.current(&mut session));
    assert_eq!(users.check(&session, "FLOW.CLAIM_DUE", NOW), Ok(()));
    Ok(())
}

/// Issuing or renewing a login wakes no connection and writes no file;
/// revoking it wakes them.
#[test]
fn only_a_revoked_login_wakes_the_connections() -> TestResult {
    let users = view(SCALER)?;
    let saved = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&saved);
    users.on_change(Box::new(move || {
        seen.fetch_add(1, Ordering::SeqCst);
    }));
    let mut session = sign_in(&users, NOW)?;
    let before = users.generation();
    issue(&users, b"mailer.2")?;
    let login = users.get(b"mailer.1").ok_or("no login")?;
    users.put(b"mailer.1", Some(login.until(END + 5_000)));
    assert_eq!(users.generation(), before);
    // The session goes on until the new end, and a new one gets the same.
    assert_eq!(session.left(|| END), Some(Duration::from_millis(5_000)));
    assert_eq!(users.check(&session, "FLOW.CLAIM_DUE", END), Ok(()));
    assert!(users.current_with_clock(&mut session, || END + 4_999));
    assert!(!users.current_with_clock(&mut session, || END + 5_000));
    assert_eq!(sign_in(&users, END)?.expires_at_ms(), Some(END + 5_000));
    let shown = users.get(b"mailer.1").ok_or("no login")?;
    assert_eq!(shown.expires_at_ms(), Some(END + 5_000));

    // One that ends sooner has to be looked at now.
    users.put(b"mailer.1", Some(shown.until(NOW + 1)));
    assert_eq!(users.generation(), before + 1);
    users.put_at(b"mailer.1", None, || NOW);
    assert_eq!(users.generation(), before + 2);
    assert!(!users.current(&mut session));
    // One that ended has no connection left to close.
    users.put_at(b"mailer.2", None, || END);
    assert_eq!(users.generation(), before + 2);
    assert_eq!(users.get(b"mailer.2"), None);
    assert_eq!(saved.load(Ordering::SeqCst), 0, "no file was written");
    Ok(())
}

/// The users are told without the logins, and the logins by who issued them.
#[test]
fn logins_are_not_among_the_users() -> TestResult {
    let users = view(SCALER)?;
    issue(&users, b"mailer.2")?;
    assert_eq!(users.names(), [b"default".to_vec(), b"scaler".to_vec()]);
    assert_eq!(users.all().len(), 2);
    assert_eq!(users.issued_count(b"scaler"), (2, 2));
    assert_eq!(users.issued_count(b"other"), (0, 2));
    assert_eq!(users.issued_names(Some(b"scaler")).len(), 2);
    assert_eq!(users.issued(None).len(), 2);
    assert_eq!(users.issued(Some(b"other")).len(), 0);
    assert_eq!(users.ended(END - 1, None, 9).len(), 0);
    assert_eq!(users.ended(END, None, 1), [b"mailer.1".to_vec()]);
    assert_eq!(users.ended(END, None, 9).len(), 2);

    // A snapshot leaves both, and the sessions they have.
    let mut session = sign_in(&users, NOW)?;
    let all: Vec<(Vec<u8>, User)> = users.all().into_iter().chain(users.issued(None)).collect();
    users.replace(all);
    assert_eq!(users.issued_count(b"scaler"), (2, 2));
    assert_eq!(users.names().len(), 2);
    assert!(users.current(&mut session));
    users.replace(users.all());
    assert_eq!(users.issued_count(b"scaler"), (0, 0));
    assert!(!users.current(&mut session));
    Ok(())
}

/// A node without users that issues one stays open to all, and the login has
/// only what it was given.
#[test]
fn a_login_of_the_open_default_user_is_held_to_its_rules() -> TestResult {
    let users = Users::default();
    let words = ["TTL", "60", "~acme:*", "+flow.get"].map(|word| word.as_bytes().to_vec());
    let default = users.get(b"default").ok_or("no default")?;
    let kept = secret::digest(b"random");
    let login = Issue::read(&words)?
        .login(b"default", &default, kept, NOW)
        .map_err(|refusal| format!("{refusal:?}"))?;
    users.put(b"mailer.1", Some(login));
    let open = users.open();
    assert!(!open.auth_pending());
    assert_eq!(users.check(&open, "ACL.SETUSER", NOW), Ok(()));
    let session = sign_in(&users, NOW)?;
    assert_eq!(users.check(&session, "FLOW.GET", NOW), Ok(()));
    assert!(refused(&users.check(&session, "FLOW.CREATE", NOW)));
    assert!(refused(&users.check(&session, "ACL.SETUSER", NOW)));
    assert!(refused(&users.check_touched(
        &session,
        "FLOW.GET",
        &Keys(&[b"beta:1"])
    )));
    Ok(())
}

/// A user without a name cannot issue: the view keeps no login of one, so
/// nothing would count, list or remove it.
#[test]
fn a_user_without_a_name_issues_nothing() -> TestResult {
    let nameless = make_user(SCALER)?;
    let words = ["TTL", "60", "~acme:*", "+@worker"].map(|word| word.as_bytes().to_vec());
    let login = Issue::read(&words)?.login(b"", &nameless, secret::digest(b"random"), NOW);
    assert!(
        matches!(&login, Err(Refusal::NoPerm(why)) if why.contains("may not issue")),
        "{login:?}"
    );
    Ok(())
}

/// A connection that did not sign in runs as `default` or as nobody yet.
/// Either way it stays when `default` ends: how else would one sign in?
#[test]
fn a_connection_that_did_not_sign_in_outlives_the_default_user() -> TestResult {
    for password in ["#pbkdf2-sha256$100000$c2FsdA$ZGlnZXN0", "nopass"] {
        let admin = ["on", password, "~*", "+@all"];
        let users = Users::default();
        users.put(b"admin", Some(make_user(&admin)?));
        users.put(
            b"default",
            Some(make_user(&["on", "nopass", "~*", "+@all", "expireat:1"])?),
        );
        let mut session = users.open();
        assert_eq!(session.left(|| NOW), None);
        assert!(users.current_with_clock(&mut session, || NOW), "{password}");
        let asked = users.check(&session, "PING", NOW);
        assert!(asked.is_err(), "{password}: {asked:?}");
        // Who signed in as `default` ends with it.
        let Credential::Open(mut signed) = users.credential(b"default", 0) else {
            return Err("default takes no password".to_owned());
        };
        assert_eq!(signed.left(|| NOW), Some(Duration::ZERO));
        assert!(!users.current_with_clock(&mut signed, || NOW));
    }
    Ok(())
}

/// Who may not renew is told a right there is: no rule gives a user that to
/// renew alone, and none gives it to a login.
#[test]
fn who_may_not_renew_is_told_what_is_missing() -> TestResult {
    let users = view(SCALER)?;
    let login = sign_in(&users, NOW)?;
    let told = |asked: Result<(), Refusal>| format!("{asked:?}");
    let renew = |session: &Session| told(users.check(session, "ACL.RENEW", NOW));
    assert!(renew(&login).contains("'acl.renew'"), "{}", renew(&login));
    users.put(
        b"default",
        Some(make_user(&["on", "nopass", "~*", "+@flow"])?),
    );
    let user = users.open();
    assert!(renew(&user).contains("'acl.issue'"), "{}", renew(&user));
    users.put(
        b"default",
        Some(make_user(&["on", "nopass", "+acl|issue"])?),
    );
    assert_eq!(users.check(&users.open(), "ACL.RENEW", NOW), Ok(()));
    Ok(())
}

/// Shard 0 compares the keys asked for with the issuer's, so a comparison
/// made to be long must not hold it up: it is refused once it took enough.
#[test]
fn keys_made_to_be_slow_to_compare_are_refused_soon() -> TestResult {
    let class = format!("[{}]", "a".repeat(14));
    let nested = format!("*{}c", class.repeat(120));
    let mut issuer = make_user(&["on", "nopass", "+ping", "+acl|issue"])?;
    let patterns =
        (0..4_096).map(|_| Rule::KeyPattern(KeyPattern::new(nested.clone(), Grant::ReadWrite)));
    issuer.apply(&patterns.collect::<Vec<_>>())?;
    let asked = format!("~{}d", "a".repeat(250));
    let words = ["TTL", "60", "+ping", &asked].map(|word| word.as_bytes().to_vec());
    let began = std::time::Instant::now();
    let login = Issue::read(&words)?.login(b"scaler", &issuer, secret::digest(b"random"), NOW);
    let took = began.elapsed();
    assert!(matches!(login, Err(Refusal::NoPerm(_))), "issued");
    // Without a budget it takes minutes; a busy machine takes its time too.
    assert!(took < Duration::from_secs(10), "{took:?}");
    // One of as many patterns that are not is found.
    let plain = (0..4_096)
        .map(|at| Rule::KeyPattern(KeyPattern::new(format!("tenant:{at}:*"), Grant::ReadWrite)));
    let mut issuer = make_user(&["on", "nopass", "+ping", "+acl|issue"])?;
    issuer.apply(&plain.collect::<Vec<_>>())?;
    let asked: Vec<String> = (4_064..4_096)
        .map(|at| format!("~tenant:{at}:mail:*"))
        .collect();
    let words = ["TTL", "60", "+ping"]
        .into_iter()
        .chain(asked.iter().map(String::as_str));
    let words: Vec<Vec<u8>> = words.map(|word| word.as_bytes().to_vec()).collect();
    Issue::read(&words)?
        .login(b"scaler", &issuer, secret::digest(b"random"), NOW)
        .map_err(|refusal| format!("{refusal:?}"))?;
    Ok(())
}
