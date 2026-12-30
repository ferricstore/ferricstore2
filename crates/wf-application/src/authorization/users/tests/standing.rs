//! What a claim that waits asks of its user's rights (ADR-062).

use std::sync::atomic::{AtomicI64, Ordering};

use super::super::super::{Credential, Rule, User, Users};
use super::logins::{END, NOW, SCALER, change, issue, sign_in, view};
use super::make_user;
use crate::commands::queue::{Cancellation, Closed};

type TestResult = Result<(), String>;

/// [`NOW`] as the server's clock tells it.
fn now() -> i64 {
    1_000_000
}

/// Whether what `session` waits for is cancelled by `change`.
fn cancels(
    users: &Users,
    session: &super::super::super::Session,
    change: impl FnOnce(&Users) -> TestResult,
) -> Result<bool, String> {
    let waits = Closed::new().of(session, now);
    if waits.is_cancelled() {
        return Err("cancelled before the change".to_owned());
    }
    let before = Cancellation::global_epoch();
    change(users)?;
    let cancelled = waits.is_cancelled();
    if cancelled && Cancellation::global_epoch() == before {
        return Err("no board was told to look".to_owned());
    }
    Ok(cancelled)
}

#[test]
fn a_change_of_the_issuer_s_rights_ends_what_its_logins_wait_for() -> TestResult {
    let rules: [(&str, &[Rule]); 4] = [
        ("off", &[Rule::Off]),
        ("no keys", &[Rule::ResetKeys]),
        (
            "no claims",
            &[Rule::RemoveCommand("FLOW.CLAIM_DUE".to_owned())],
        ),
        ("an end", &[Rule::ExpireAt(END)]),
    ];
    for (what, rules) in rules {
        let users = view(SCALER)?;
        let session = sign_in(&users, NOW)?;
        let ended = cancels(&users, &session, |users| change(users, b"scaler", rules))?;
        assert!(ended, "{what}");
    }
    let users = view(SCALER)?;
    let session = sign_in(&users, NOW)?;
    assert!(cancels(&users, &session, |users| {
        users.put(b"scaler", None);
        Ok(())
    })?);
    Ok(())
}

#[test]
fn what_leaves_a_login_its_rights_ends_nothing_it_waits_for() -> TestResult {
    let users = view(SCALER)?;
    let session = sign_in(&users, NOW)?;
    let renewed = cancels(&users, &session, |users| {
        let login = users.get(b"mailer.1").ok_or("no login")?;
        users.put(b"mailer.1", Some(login.until(END + 60_000)));
        Ok(())
    })?;
    let unchanged = cancels(&users, &session, |users| {
        change(users, b"scaler", &[Rule::On])
    })?;
    let others = cancels(&users, &session, |users| {
        users.put(b"other", Some(make_user(SCALER)?));
        issue(users, b"mailer.2")
    })?;
    assert_eq!((renewed, unchanged, others), (false, false, false));
    // Nor does a snapshot that has them all; what waits hears of the change
    // after it.
    let mut all = users.all();
    all.extend(users.issued(None));
    assert!(!cancels(&users, &session, |users| {
        users.replace(all);
        Ok(())
    })?);
    assert!(cancels(&users, &session, |users| {
        users.replace([(b"scaler".to_vec(), make_user(SCALER)?)]);
        Ok(())
    })?);
    Ok(())
}

/// A login that is revoked after it was renewed ends what waited since
/// before the renewal.
#[test]
fn a_renewed_login_that_is_revoked_ends_what_it_waits_for() -> TestResult {
    let users = view(SCALER)?;
    let session = sign_in(&users, NOW)?;
    let login = users.get(b"mailer.1").ok_or("no login")?;
    users.put(b"mailer.1", Some(login.until(END + 60_000)));
    assert!(cancels(&users, &session, |users| {
        users.put(b"mailer.1", None);
        Ok(())
    })?);
    Ok(())
}

/// A snapshot may bring a login another end than it was renewed to: what
/// waits since before both hears of the login's end all the same.
#[test]
fn a_login_renewed_by_a_snapshot_ends_what_it_waits_for_once_revoked() -> TestResult {
    let users = view(SCALER)?;
    let session = sign_in(&users, NOW)?;
    let login = users.get(b"mailer.1").ok_or("no login")?;
    users.put(b"mailer.1", Some(login.clone().until(END + 60_000)));
    let renewed = cancels(&users, &session, |users| {
        users.replace([
            (b"scaler".to_vec(), make_user(SCALER)?),
            (b"mailer.1".to_vec(), login.until(END + 120_000)),
        ]);
        Ok(())
    })?;
    assert!(!renewed, "a longer life takes no right");
    assert_eq!(session.expires_at_ms(), Some(END + 120_000));
    assert!(cancels(&users, &session, |users| {
        users.put(b"mailer.1", None);
        Ok(())
    })?);
    Ok(())
}

/// The issuer's password is no right of its logins: a new one leaves what
/// they wait for, and what they wait for still hears of what comes after.
#[test]
fn a_new_password_of_the_issuer_ends_nothing_its_logins_wait_for() -> TestResult {
    let users = view(SCALER)?;
    let session = sign_in(&users, NOW)?;
    let password = [Rule::Hash("other".to_owned())];
    assert!(!cancels(&users, &session, |users| {
        change(users, b"scaler", &password)
    })?);
    assert!(cancels(&users, &session, |users| {
        change(users, b"scaler", &[Rule::ResetKeys])
    })?);
    // What waits in the issuer's own name ends: it signed in with the old
    // one.
    let users = view(&["on", "nopass", "~*", "+@all"])?;
    let Credential::Open(session) = users.credential(b"scaler", NOW) else {
        return Err("no sign-in".to_owned());
    };
    assert!(cancels(&users, &session, |users| {
        change(users, b"scaler", &password)
    })?);
    Ok(())
}

static CLOCK: AtomicI64 = AtomicI64::new(0);

fn clock() -> i64 {
    CLOCK.load(Ordering::Relaxed)
}

/// Nobody has to tell what waits that its user ended: not that the login was
/// renewed to a sooner end, nor that the connection signed in as another.
#[test]
fn what_waits_ends_with_its_user_by_the_clock() -> TestResult {
    let at = |ms: u64| -> TestResult {
        let ms = i64::try_from(ms).map_err(|error| error.to_string())?;
        CLOCK.store(ms, Ordering::Relaxed);
        Ok(())
    };
    at(NOW)?;
    let users = view(SCALER)?;
    let waits = Closed::new().of(&sign_in(&users, NOW)?, clock);
    let login = users.get(b"mailer.1").ok_or("no login")?;
    users.put(b"mailer.1", Some(login.until(NOW + 2_000)));
    at(NOW + 1_999)?;
    assert!(!waits.is_cancelled());
    at(NOW + 2_000)?;
    assert!(waits.is_cancelled());

    // A user who ends, with whom a connection goes on that never signed in.
    at(NOW)?;
    let users = Users::default();
    let ends = make_user(&["on", "nopass", "~*", "+@all", "expireat:1002000"])?;
    users.put(b"default", Some(ends));
    let waits = Closed::new().of(&users.open(), clock);
    assert!(!waits.is_cancelled());
    at(NOW + 2_000)?;
    assert!(waits.is_cancelled());
    Ok(())
}

/// A clock set back may put a login's end in the future again, after the
/// login was removed: it stays ended.
#[test]
fn a_removed_login_stays_ended_when_the_clock_is_set_back() -> TestResult {
    let users = view(SCALER)?;
    let mut session = sign_in(&users, NOW)?;
    users.put_at(b"mailer.1", None, || END + 1);
    assert!(!users.current_with_clock(&mut session, || NOW));
    assert!(users.check(&session, "PING", NOW).is_err());
    Ok(())
}

/// The `default` user before any change comes back with a snapshot that has
/// none, and what waits as that one is not cancelled.
#[test]
fn a_default_user_that_is_back_waits_again() -> TestResult {
    let users = Users::default();
    let before = users.open();
    let changed = |users: &Users| {
        users.put(
            b"default",
            Some(make_user(&["on", "nopass", "~*", "+ping"])?),
        );
        Ok(())
    };
    assert!(cancels(&users, &before, changed)?);
    let held = users.open();
    assert!(cancels(&users, &held, |users| {
        users.replace(Vec::<(Vec<u8>, User)>::new());
        Ok(())
    })?);
    assert!(!Closed::new().of(&users.open(), now).is_cancelled());
    Ok(())
}
