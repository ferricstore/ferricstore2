//! What an issuer may give (ADR-062): nothing it may not do itself.

use super::super::{Refusal, Renewals, User, parse_rule, secret};
use super::{Issue, itself, may_issue, renewed};

type TestResult = Result<(), String>;

const NOW: u64 = 1_000_000;

fn words(text: &str) -> Vec<Vec<u8>> {
    text.split(' ')
        .map(|word| word.as_bytes().to_vec())
        .collect()
}

fn user(rules: &str) -> Result<User, String> {
    let mut user = User::new();
    let rules = words(rules)
        .iter()
        .map(|rule| parse_rule(rule))
        .collect::<Result<Vec<_>, _>>()?;
    user.apply(&rules)?;
    Ok(user)
}

/// What issuer `rules` gets for `ACL ISSUE <asked>`.
fn ask(rules: &str, asked: &str) -> Result<User, String> {
    let kept = secret::digest(b"random");
    Issue::read(&words(asked))?
        .login(b"scaler", &user(rules)?, kept, NOW)
        .map_err(told)
}

fn told(refusal: Refusal) -> String {
    match refusal {
        Refusal::NoAuth => "NOAUTH".to_owned(),
        Refusal::NoPerm(why) => why,
    }
}

const SCALER: &str = "on ~acme:* +@worker +flow.get +acl|issue";

#[test]
fn an_issuer_gives_what_it_may_do_itself() -> TestResult {
    let login = ask(
        SCALER,
        "TTL 60 NAME mailer TYPE mail TYPE sms ~acme:* +@worker",
    )?;
    assert_eq!(login.issuer(), Some(b"scaler".as_slice()));
    assert_eq!(login.expires_at_ms(), Some(NOW + 60_000));
    assert_eq!(login.types(), words("mail sms"));
    for command in ["FLOW.CLAIM_DUE", "FLOW.COMPLETE_MANY", "HELLO", "SHARDS"] {
        assert!(login.allows(command), "{command}");
    }
    assert!(!login.allows("FLOW.HISTORY"), "it was not asked for");
    // It is kept as a line of its own and read back the same.
    assert_eq!(User::decode(&login.encode())?, login);
    Ok(())
}

/// An issuer with a pattern for each of many tenants gives keys within the
/// last of them, however alike they are: what comparing may take is for
/// patterns made to take long.
#[test]
fn an_issuer_with_many_patterns_gives_its_own() -> TestResult {
    let own = |count: u32, glob: &dyn Fn(u32) -> String| {
        let keys: Vec<String> = (1..=count).map(glob).collect();
        format!("on {} +@worker +acl|issue", keys.join(" "))
    };
    let asked = |count: u32, glob: &dyn Fn(u32) -> String| {
        let keys: Vec<String> = (count - 31..=count).map(glob).collect();
        format!("TTL 60 {} +@worker", keys.join(" "))
    };
    let middle = |tenant: u32| format!("~*:tenant-{tenant:04}:*");
    let narrow = |tenant: u32| format!("~us-east:tenant-{tenant:04}:orders:create:*");
    ask(&own(400, &middle), &asked(400, &narrow))?;
    let end = |tenant: u32| format!("~*:{tenant:04}:prod-events");
    let narrow = |tenant: u32| format!("~us:{tenant:04}:prod-events");
    ask(&own(1_200, &end), &asked(1_200, &narrow))?;
    let stars = |tenant: u32| format!("~acme:tenant-{tenant:04}:*:jobs:*");
    let narrow = |tenant: u32| format!("~acme:tenant-{tenant:04}:eu:jobs:mail:*");
    ask(&own(1_200, &stars), &asked(1_200, &narrow))?;
    // As they are, as many as a user may have.
    ask(&own(4_096, &middle), &asked(4_096, &middle))?;
    // One that reads and one that writes give both together.
    ask(
        "on %R~*:a:* %W~*:a:* +@worker +acl|issue",
        "TTL 60 ~eu:a:* +@worker",
    )?;
    Ok(())
}

/// Each way to ask for more than the issuer has.
#[test]
fn an_issuer_cannot_give_more_than_it_has() {
    for asked in [
        // Commands it may not run, by name, in any case, by category.
        "TTL 60 ~acme:* +flow.query",
        "TTL 60 ~acme:* +FLOW.Query",
        "TTL 60 ~acme:* +@flow",
        "TTL 60 ~acme:* +@FLOW",
        "TTL 60 ~acme:* +@worker +cluster.promote",
        "TTL 60 ~acme:* +acl|whoami",
        "TTL 60 ~acme:* +acl.whoami",
        // Keys that are not all its own.
        "TTL 60 ~* +flow.get",
        "TTL 60 allkeys +flow.get",
        "TTL 60 ~acme* +flow.get",
        "TTL 60 ~acm?:* +flow.get",
        "TTL 60 ~[a-b]cme:* +flow.get",
        "TTL 60 ~ACME:* +flow.get",
        "TTL 60 ~beta:* +flow.get",
        "TTL 60 ~acme:* ~beta:* +flow.get",
        "TTL 60 ~acme:* %R~beta:* +flow.get",
        "TTL 60 ~acme:* %W~beta:* +flow.get",
    ] {
        let refused = ask(SCALER, asked);
        assert!(
            refused.as_ref().is_err_and(|why| why.starts_with("NOPERM")),
            "{asked}: {refused:?}"
        );
    }
}

/// An issuer that only reads some keys gives them only to read.
#[test]
fn a_right_to_read_is_not_given_to_write() -> TestResult {
    let reader = "on %R~acme:* %W~out:* +flow.get +flow.create +acl|issue";
    ask(reader, "TTL 60 %R~acme:* %W~out:1 +flow.get")?;
    for asked in [
        "TTL 60 ~acme:* +flow.get",
        "TTL 60 %W~acme:* +flow.create",
        "TTL 60 %R~out:* +flow.get",
        "TTL 60 ~out:* +flow.create",
    ] {
        assert!(ask(reader, asked).is_err(), "{asked}");
    }
    // Two patterns together grant both.
    ask(
        "on %R~acme:* %W~acme:* +flow.get +acl|issue",
        "TTL 60 ~acme:1 +flow.get",
    )?;
    Ok(())
}

/// What makes users or logins is never given, not by one who may do all.
#[test]
fn a_login_can_make_no_user_and_no_login() -> TestResult {
    for asked in [
        "TTL 60 ~* +acl|setuser",
        "TTL 60 ~* +ACL.SETUSER",
        "TTL 60 ~* +acl|deluser",
        "TTL 60 ~* +acl|load",
        "TTL 60 ~* +acl|issue",
        "TTL 60 ~* +flow.get +ACL.Issue",
        "TTL 60 ~* +@admin",
        "TTL 60 ~* +@all",
        "TTL 60 ~* allcommands",
    ] {
        let refused = ask("on ~* +@all", asked);
        assert!(refused.is_err(), "{asked}");
    }
    let login = ask(
        "on ~* +@all",
        "TTL 60 ~* +@admin -acl|setuser -acl|deluser -acl|load",
    )?;
    for command in ["ACL.SETUSER", "ACL.DELUSER", "ACL.LOAD", "ACL.ISSUE"] {
        assert!(!login.allows(command), "{command}");
    }
    // Nor does a kept line that says otherwise give it.
    let line = login.encode();
    let line = String::from_utf8(line).map_err(|error| error.to_string())?;
    let forged = User::decode(format!("{line} +acl|setuser +acl|issue").as_bytes())?;
    assert!(!forged.allows("ACL.SETUSER") && !forged.allows("ACL.ISSUE"));
    Ok(())
}

#[test]
fn only_words_for_keys_and_commands_are_rules_of_a_login() {
    for asked in [
        "TTL 60 ~acme:* +flow.get on",
        "TTL 60 ~acme:* +flow.get >password",
        "TTL 60 ~acme:* +flow.get nopass",
        "TTL 60 ~acme:* +flow.get reset",
        "TTL 60 ~acme:* +flow.get resetkeys",
        "TTL 60 ~acme:* +flow.get persist",
        "TTL 60 ~acme:* +flow.get expireat:9999999999999",
        "TTL 60 ~acme:* +flow.get &*",
        "TTL 60 ~acme:* +flow.get issuedby:bYWRtaW4",
        "TTL 60 ~acme:* +flow.get type:bbWFpbA",
        "TTL 60 ~acme:* +flow.get renews:1:2",
        "TTL 60 ~acme:* +acl|renew",
        "TTL 60 MAX 59 ~acme:* +flow.get",
        "TTL 60 MAX 604801 ~acme:* +flow.get",
        "TTL 60 MAX 70 MAX 80 ~acme:* +flow.get",
        "MAX 60 ~acme:* +flow.get",
        // Something is missing, or no time a login lasts.
        "~acme:* +flow.get",
        "TTL 60 ~acme:*",
        "TTL 60 +flow.get",
        "TTL 60 ~acme:* +flow.get -flow.get",
        "TTL",
        "TTL 0 ~acme:* +flow.get",
        "TTL -1 ~acme:* +flow.get",
        "TTL +5 ~acme:* +flow.get",
        "TTL 1.5 ~acme:* +flow.get",
        "TTL 604801 ~acme:* +flow.get",
        "TTL 99999999999999999999 ~acme:* +flow.get",
        "TTL 60 TTL 70 ~acme:* +flow.get",
        "TTL 60 NAME a NAME b ~acme:* +flow.get",
        "TTL 60 NAME a:b ~acme:* +flow.get",
        "TTL 60 NAME a@b ~acme:* +flow.get",
        "TTL 60 ~acme:* +flow.get TYPE",
    ] {
        let refused = ask(SCALER, asked);
        assert!(
            refused.as_ref().is_err_and(|why| why.starts_with("ERR")),
            "{asked}: {refused:?}"
        );
    }
}

#[test]
fn a_login_ends_no_later_than_its_issuer() -> TestResult {
    let until = NOW + 5_000;
    let login = ask(
        &format!("on expireat:{until} ~* +@all"),
        "TTL 60 ~acme:* +flow.get",
    )?;
    assert_eq!(login.expires_at_ms(), Some(until));
    Ok(())
}

/// `MAX` is kept with the login and lets it renew itself, nothing else.
#[test]
fn a_login_with_a_last_end_may_renew_itself() -> TestResult {
    let login = ask(SCALER, "TTL 60 MAX 600 TYPE mail ~acme:* +@worker")?;
    let renewals = Renewals {
        ttl_ms: 60_000,
        until_ms: NOW + 600_000,
    };
    assert_eq!(login.renewals(), Some(renewals));
    assert_eq!(login.expires_at_ms(), Some(NOW + 60_000));
    assert!(login.allows("ACL.RENEW") && !login.allows("ACL.ISSUE"));
    assert_eq!(User::decode(&login.encode())?, login);
    let issuer = user(SCALER)?;
    let may = |login: &User, issuer: &User| itself(login, b"scaler", issuer, NOW).map_err(told);
    assert_eq!(may(&login, &issuer), Ok(renewals));
    for gone in [
        "on ~acme:* +@worker",
        "off +acl|issue",
        "on expireat:1 +@all",
    ] {
        assert!(may(&login, &user(gone)?).is_err(), "{gone}");
    }

    let plain = ask(SCALER, "TTL 60 ~acme:* +@worker")?;
    assert!(plain.renewals().is_none() && !plain.allows("ACL.RENEW"));
    assert!(may(&plain, &issuer).is_err());
    // Of users, who may issue may renew.
    for rules in [
        "on +acl|issue",
        "on +@all",
        "on +@all -acl|issue",
        "on +@flow",
    ] {
        let kept = user(rules)?;
        assert_eq!(
            kept.allows("ACL.RENEW"),
            kept.allows("ACL.ISSUE"),
            "{rules}"
        );
    }
    Ok(())
}

/// A renewal ends at the first of what was asked, the last end and the
/// issuer's, and never before the login did.
#[test]
fn when_a_renewed_login_ends() -> TestResult {
    let login = ask(SCALER, "TTL 60 MAX 600 ~acme:* +@worker")?;
    let plain = ask(SCALER, "TTL 60 ~acme:* +@worker")?;
    let issuer = user(SCALER)?;
    let ending = user(&format!("on expireat:{} +@all", NOW + 90_000))?;
    let ended = user(&format!("on expireat:{} +@all", NOW + 5_000))?;
    for (login, issuer, ttl_ms, after) in [
        (&login, &issuer, 100_000, 100_000),
        (&login, &issuer, 700_000, 600_000),
        (&login, &issuer, u64::MAX, 600_000),
        (&login, &issuer, 1_000, 60_000),
        (&login, &ending, 100_000, 90_000),
        (&login, &ended, 100_000, 60_000),
        (&plain, &issuer, 700_000, 700_000),
        (&plain, &issuer, 1_000, 60_000),
    ] {
        assert_eq!(renewed(login, issuer, ttl_ms, NOW), NOW + after, "{ttl_ms}");
    }
    Ok(())
}

#[test]
fn who_may_issue() -> TestResult {
    for (rules, may) in [
        ("on +acl|issue", true),
        ("on +ACL.ISSUE", true),
        ("on +@all", true),
        ("on +acl|setuser", true),
        ("on +@admin", true),
        ("on +@all -acl|issue", false),
        ("on +acl|setuser -acl|issue", false),
        ("on +@worker", false),
        ("on +@flow +@connection", false),
        ("off +@all", false),
        ("on expireat:1 +@all", false),
        ("on +acl|issue -@all", false),
        ("on +acl|issue reset on", false),
        ("on +@all -acl|setuser", false),
    ] {
        let kept = user(rules)?;
        assert_eq!(may_issue(b"a", &kept, NOW).is_ok(), may, "{rules}");
        // A user is the same once kept and read back.
        assert_eq!(User::decode(&kept.encode())?, kept, "{rules}");
    }
    // A login may not, whatever its line says.
    let login = ask(SCALER, "TTL 60 ~acme:* +@worker")?;
    assert!(may_issue(b"mailer", &login, NOW).is_err());
    Ok(())
}

/// Half a login is no user: it stays out of the view and cannot sign in.
#[test]
fn half_a_temporary_login_is_not_read() -> TestResult {
    let digest = secret::digest(b"random");
    let whole = format!("on expireat:9 #{digest} issuedby:bYQ ~* resetchannels -@all +ping");
    User::decode(whole.as_bytes())?;
    for part in [
        "expireat:9 ".to_owned(),
        format!("#{digest} "),
        "issuedby:bYQ ".to_owned(),
    ] {
        let half = whole.replace(&part, "");
        assert!(User::decode(half.as_bytes()).is_err(), "{half}");
    }
    for bad in [
        "issuedby:YQ",
        "issuedby:b",
        "issuedby:b*",
        "type:x",
        "renews:1:2",
    ] {
        let line = whole.replace("issuedby:bYQ", bad);
        assert!(User::decode(line.as_bytes()).is_err(), "{line}");
    }
    User::decode(format!("{whole} renews:1:2").as_bytes())?;
    for bad in [
        "renews:",
        "renews:1",
        "renews:1:",
        "renews:1:-2",
        "renews:1:2:3",
        "renews:1:x",
    ] {
        let line = format!("{whole} {bad}");
        assert!(User::decode(line.as_bytes()).is_err(), "{line}");
    }
    Ok(())
}
