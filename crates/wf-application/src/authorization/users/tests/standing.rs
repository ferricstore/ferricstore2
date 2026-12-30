//! What a claim that waits asks of its user's rights (ADR-062).

use super::super::super::{Rule, User, Users};
use super::logins::{END, NOW, SCALER, change, issue, sign_in, view};
use super::make_user;
use crate::commands::queue::{Cancellation, Closed};

type TestResult = Result<(), String>;

/// Whether what `session` waits for is cancelled by `change`.
fn cancels(
    users: &Users,
    session: &super::super::super::Session,
    change: impl FnOnce(&Users) -> TestResult,
) -> Result<bool, String> {
    let waits = Closed::new().of(session);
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
    assert!(!Closed::new().of(&users.open()).is_cancelled());
    Ok(())
}
