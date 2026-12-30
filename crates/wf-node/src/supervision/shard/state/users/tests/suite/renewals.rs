//! What a renewal does to a temporary login (ADR-064), by whoever asks.

use super::*;

#[test]
fn a_login_is_renewed_until_it_ends_and_never_past_its_issuer() -> TestResult {
    let mut member = member()?;
    let until = NOW + 100_000;
    member.set("scaler", &format!("on nopass ~* +@all expireat:{until}"))?;
    member.issue("scaler", "m.1")?;
    let ends = |member: &Member| {
        member
            .users
            .get(b"m.1")
            .and_then(|user| user.expires_at_ms())
    };
    assert_eq!(ends(&member), Some(NOW + 60_000));
    let last = NOW + 59_999;
    member.login("scaler", renew("m.1", 60_000), last).0?;
    assert_eq!(ends(&member), Some(until), "as its issuer");
    // Once it ended, it is over.
    let (reply, logged) = member.login("default", renew("m.1", 60_000), until);
    assert!(reply.is_err() && logged.is_none());
    // Nor is a user renewed as a login is.
    for name in ["scaler", "default", "nobody"] {
        let (reply, _) = member.login("default", renew(name, 60_000), NOW);
        assert!(reply.is_err(), "{name}");
    }
    Ok(())
}

/// The end shard 0 keeps for `m.1`.
fn end(member: &Member) -> Option<u64> {
    let login = member.users.get(b"m.1")?;
    login.expires_at_ms()
}

fn with_max(member: &mut Member, max: &str) -> TestResult {
    let words = ["TTL", "60", "MAX", max, "~acme:*", "+ping"];
    let words = words.map(|word| word.as_bytes().to_vec());
    let change = LoginChange::Issue {
        name: b"m.1".to_vec(),
        issue: Box::new(Issue::read(&words)?),
        digest: secret::digest(b"random"),
    };
    member.login("scaler", change, NOW).0?;
    Ok(())
}

/// Itself, a minute at a time; its issuer as long as it asks for; nobody
/// past the last end, and once it ended nobody at all.
#[test]
fn no_one_renews_a_login_past_its_last_end() -> TestResult {
    let mut member = member()?;
    member.set("scaler", "on nopass ~* +@all")?;
    with_max(&mut member, "300")?;
    member.login("m.1", renew("m.1", 600_000), NOW + 30_000).0?;
    assert_eq!(end(&member), Some(NOW + 90_000), "a minute at a time");
    member
        .login("scaler", renew("m.1", 120_000), NOW + 30_000)
        .0?;
    assert_eq!(end(&member), Some(NOW + 150_000));
    member.login("m.1", renew("m.1", 60_000), NOW + 149_999).0?;
    for (caller, at) in [("m.1", 200_000), ("m.1", 259_000), ("scaler", 260_000)] {
        member.login(caller, renew("m.1", 600_000), NOW + at).0?;
    }
    assert_eq!(end(&member), Some(NOW + 300_000));
    for caller in ["m.1", "scaler", "default"] {
        let late = member.login(caller, renew("m.1", 60_000), NOW + 299_999);
        assert!(
            late.0.is_ok() && late.1.is_none(),
            "{caller}: nothing to log"
        );
        let late = member.login(caller, renew("m.1", 60_000), NOW + 300_000);
        assert!(late.0.is_err() && late.1.is_none(), "{caller}");
    }
    assert_eq!(end(&member), Some(NOW + 300_000));
    Ok(())
}

/// One that is late or asks for less takes nothing away, and logs nothing.
#[test]
fn a_shorter_renewal_changes_nothing() -> TestResult {
    let mut member = member()?;
    member.set("scaler", "on nopass ~* +@all")?;
    with_max(&mut member, "3000")?;
    member.login("scaler", renew("m.1", 1_800_000), NOW).0?;
    for (caller, ttl_ms) in [("m.1", 60_000), ("scaler", 1_000), ("default", 1_799_999)] {
        let (reply, logged) = member.login(caller, renew("m.1", ttl_ms), NOW);
        let told = reply?.get(b"expires_at_ms").cloned();
        assert_eq!(told, Some(Term::int(NOW + 1_800_000)), "{caller}");
        assert!(logged.is_none(), "{caller}");
    }
    assert_eq!(end(&member), Some(NOW + 1_800_000));
    Ok(())
}

/// What is told is the end that counts: the issuer's, when it was given an
/// earlier one since.
#[test]
fn a_renewal_tells_the_end_of_the_issuer_when_it_comes_first() -> TestResult {
    let mut member = member()?;
    member.set("scaler", "on nopass ~* +@all")?;
    with_max(&mut member, "3000")?;
    member.set("scaler", &format!("expireat:{}", NOW + 20_000))?;
    let told = member.login("m.1", renew("m.1", 60_000), NOW + 10_000).0?;
    assert_eq!(told.get(b"expires_at_ms"), Some(&Term::int(NOW + 20_000)));
    // So is the last end: once the two are the same there is no more to get.
    let last = told.get(b"max_expires_at_ms");
    assert_eq!(last, Some(&Term::int(NOW + 20_000)));
    // It is told, not kept: the issuer may be given more time again.
    member.set("scaler", &format!("expireat:{}", NOW + 9_000_000))?;
    let told = member.login("m.1", renew("m.1", 60_000), NOW + 10_000).0?;
    assert_eq!(told.get(b"expires_at_ms"), Some(&Term::int(NOW + 70_000)));
    let last = told.get(b"max_expires_at_ms");
    assert_eq!(last, Some(&Term::int(NOW + 3_000_000)));
    member.set("scaler", &format!("expireat:{}", NOW + 20_000))?;
    // With the issuer over, it is too.
    let late = member.login("m.1", renew("m.1", 60_000), NOW + 20_000).0;
    assert!(late.is_err());
    member.set("scaler", "persist -acl|issue")?;
    let late = member.login("m.1", renew("m.1", 60_000), NOW + 20_000).0;
    assert!(matches!(late, Err(ServiceError::NoPerm(_))), "{late:?}");
    Ok(())
}
