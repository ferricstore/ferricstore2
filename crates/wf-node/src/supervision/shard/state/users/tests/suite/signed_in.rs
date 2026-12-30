//! Whether whoever asks is still signed in, as shard 0 knows it (ADR-064): a
//! member that is behind passes on what a session asks that ended.

use super::*;

fn issue() -> TestResult<LoginChange> {
    let words = ["TTL", "60", "MAX", "600", "~acme:*", "+ping"];
    Ok(LoginChange::Issue {
        name: b"m.2".to_vec(),
        issue: Box::new(Issue::read(&words.map(|word| word.as_bytes().to_vec()))?),
        digest: secret::digest(b"random"),
    })
}

/// Every change a caller may ask for.
fn changes() -> TestResult<Vec<LoginChange>> {
    Ok(vec![
        issue()?,
        renew("m.1", 60_000),
        LoginChange::Revoke(Revoked::Named(vec![b"m.1".to_vec()])),
        LoginChange::Revoke(Revoked::Of(b"scaler".to_vec())),
    ])
}

/// Fails unless each change is refused as of a session that ended, with
/// nothing stored.
fn refused(member: &mut Member, caller: &SignedIn, why: &str) -> TestResult {
    let stored = member.stored();
    let refusal = ServiceError::NoAuth("NOAUTH session credentials changed".to_owned());
    for change in changes()? {
        let (reply, logged) = member.login_as(caller.clone(), change, NOW + 1);
        if reply != Err(refusal.clone()) || logged.is_some() || member.stored() != stored {
            return Err(format!("{why}, and it was answered {reply:?}").into());
        }
    }
    Ok(())
}

#[test]
fn whoever_signed_in_before_the_user_changed_is_refused() -> TestResult {
    let mut member = member()?;
    member.set("scaler", "on nopass ~* +@all")?;
    member.issue("scaler", "m.1")?;
    let before = member.signed_in("scaler");
    member.set("scaler", "on #pbkdf2-sha256$1$AA$AA")?;
    refused(&mut member, &before, "it has a password now")?;
    let before = member.signed_in("scaler");
    for (rules, why) in [
        ("nopass", "it has no password"),
        ("off", "it is off"),
        ("on expireat:4100000000000", "it expires"),
    ] {
        member.set("scaler", rules)?;
        refused(&mut member, &before, why)?;
    }
    member.set("scaler", "on #pbkdf2-sha256$1$AA$BB")?;
    refused(&mut member, &before, "it has another password")?;
    // Whoever signed in since is not.
    let since = member.signed_in("scaler");
    for change in changes()? {
        member.login_as(since.clone(), change, NOW + 1).0?;
    }
    member.change(UserChange::Delete(b"scaler".to_vec()))?;
    refused(&mut member, &since, "it is gone")
}

/// Whoever is on as `default` without signing in stays that, also once
/// others have passwords, until `default` itself changes.
#[test]
fn default_is_signed_in_until_it_changes() -> TestResult {
    let mut member = member()?;
    let before = member.signed_in("default");
    member.set("scaler", "~* +@all")?;
    member.set("scaler", "on #pbkdf2-sha256$1$AA$AA")?;
    member.login_as(before.clone(), issue()?, NOW).0?;
    member.set("default", "off")?;
    refused(&mut member, &before, "default is off")
}

#[test]
fn a_change_to_what_a_caller_may_do_leaves_it_signed_in() -> TestResult {
    let mut member = member()?;
    member.set("scaler", "~* +@all")?;
    member.set("scaler", "on #pbkdf2-sha256$1$AA$AA")?;
    let before = member.signed_in("scaler");
    member.set("scaler", "-flow.cancel")?;
    member.login_as(before, issue()?, NOW).0?;
    // Nor does a renewal end a login's own session, or its issuer's new
    // password.
    let login = member.signed_in("m.2");
    let mut last = None;
    for later in 1..4 {
        let (reply, logged) = member.login_as(login.clone(), renew("m.2", 60_000), NOW + later);
        reply?;
        assert!(logged.is_some());
        assert_ne!(member.users.get(b"m.2"), last);
        last = member.users.get(b"m.2");
        member.set("scaler", &format!("#pbkdf2-sha256$1$AA$A{later}"))?;
    }
    Ok(())
}
