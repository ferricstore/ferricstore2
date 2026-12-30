use std::sync::atomic::{AtomicUsize, Ordering};

use super::super::rules::parse_rule;
use super::super::touched::tests::Keys;
use super::*;

mod logins;
mod standing;

fn make_user(rules: &[&str]) -> Result<User, String> {
    let parsed = rules
        .iter()
        .map(|r| parse_rule(r.as_bytes()))
        .collect::<Result<Vec<_>, _>>()?;
    let mut user = User::new();
    user.apply(&parsed)?;
    Ok(user)
}

#[test]
fn generation_advances_monotonically_on_mutations() {
    let users = Users::default();
    assert_eq!(users.generation(), 0);
    users.put(b"alice", Some(User::default_user()));
    assert_eq!(users.generation(), 1);
    users.put(b"alice", None);
    assert_eq!(users.generation(), 2);
    users.replace(vec![(b"bob".to_vec(), User::default_user())]);
    assert_eq!(users.generation(), 3);
}

#[test]
fn open_default_fast_path_tracks_empty_catalog_and_refuses_stale_sessions() -> Result<(), String> {
    let users = Users::default();
    assert!(users.hot.open_default.load(Ordering::Acquire));

    users.replace(Vec::<(Vec<u8>, User)>::new());
    assert_eq!(users.generation(), 1);
    assert!(users.hot.open_default.load(Ordering::Acquire));
    let default_session = users.open();
    assert_eq!(users.check(&default_session, "FLOW.GET", 0), Ok(()));
    assert_eq!(
        users.check_touched(&default_session, "FLOW.GET", &Keys(&[b"any"])),
        Ok(())
    );

    users.put(b"alice", Some(User::default_user()));
    assert!(!users.hot.open_default.load(Ordering::Acquire));
    let Credential::Open(alice_session) = users.credential(b"alice", 0) else {
        return Err("expected open credential for alice".to_owned());
    };
    assert_eq!(users.check(&alice_session, "FLOW.GET", 0), Ok(()));

    users.replace(Vec::<(Vec<u8>, User)>::new());
    assert!(users.hot.open_default.load(Ordering::Acquire));
    assert!(matches!(
        users.check(&alice_session, "FLOW.GET", 0),
        Err(Refusal::NoPerm(_))
    ));
    assert!(matches!(
        users.check_touched(&alice_session, "FLOW.GET", &Keys(&[b"any"])),
        Err(Refusal::NoPerm(_))
    ));

    let stale_default = Session {
        user: None,
        revision: 1,
        seen: 0,
        auth_required: false,
        ..Session::default()
    };
    assert_eq!(
        users.check(&stale_default, "FLOW.GET", 0),
        Err(Refusal::NoAuth)
    );
    Ok(())
}

#[test]
fn compiled_session_cache_skips_clock_refreshes_on_change_and_isolates_instances()
-> Result<(), String> {
    let users = Users::default();
    users.put(
        b"alice",
        Some(make_user(&[
            "on",
            "+@flow",
            "-flow.policy.set",
            "~tenant:*",
        ])?),
    );
    let Credential::Open(mut alice) = users.credential(b"alice", 0) else {
        return Err("expected open credential for alice".to_owned());
    };
    assert!(users.fresh_cached(&alice).is_some());

    // Non-expiring cached user must not invoke the wall clock closure.
    let clock_calls = AtomicUsize::new(0);
    let tick = || {
        clock_calls.fetch_add(1, Ordering::Relaxed);
        10_000
    };
    assert_eq!(users.check_with_clock(&alice, "FLOW.GET", tick), Ok(()));
    assert!(matches!(
        users.check_with_clock(&alice, "FLOW.POLICY.SET", tick),
        Err(Refusal::NoPerm(_))
    ));
    assert_eq!(clock_calls.load(Ordering::Relaxed), 0);

    // Zero-alloc scoped key check allows matching prefix and rejects others.
    assert_eq!(
        users.check_touched(
            &alice,
            "FLOW.CREATE_MANY",
            &Keys(&[b"tenant:a", b"tenant:a", b"tenant:b"])
        ),
        Ok(())
    );
    assert!(matches!(
        users.check_touched(
            &alice,
            "FLOW.CREATE_MANY",
            &Keys(&[b"tenant:a", b"other:a"])
        ),
        Err(Refusal::NoPerm(_))
    ));

    // Permission update invalidates cache immediately; current() refreshes it.
    users.put(
        b"alice",
        Some(make_user(&["on", "+@flow", "-flow.get", "~tenant:*"])?),
    );
    assert!(users.fresh_cached(&alice).is_none());
    assert!(matches!(
        users.check_with_clock(&alice, "FLOW.GET", tick),
        Err(Refusal::NoPerm(_))
    ));
    assert!(users.current(&mut alice));
    assert!(users.fresh_cached(&alice).is_some());
    assert!(matches!(
        users.check_with_clock(&alice, "FLOW.GET", tick),
        Err(Refusal::NoPerm(_))
    ));
    assert_eq!(users.check_with_clock(&alice, "FLOW.CREATE", tick), Ok(()));

    // Expiring user invokes clock closure and rejects past expiry.
    users.put(
        b"exp",
        Some(make_user(&["on", "expireat:5000", "+@all", "~*"])?),
    );
    let Credential::Open(exp_sess) = users.credential(b"exp", 1000) else {
        return Err("expected open credential for exp".to_owned());
    };
    assert_eq!(
        users.check_with_clock(&exp_sess, "FLOW.GET", || 4999),
        Ok(())
    );
    assert!(matches!(
        users.check_with_clock(&exp_sess, "FLOW.GET", || 5000),
        Err(Refusal::NoPerm(_))
    ));

    // A session from another Users instance must never hit this instance's cache.
    let other = Users::default();
    other.put(b"alice", Some(make_user(&["on", "-@all", "~*"])?));
    assert!(other.fresh_cached(&alice).is_none());
    assert!(matches!(
        other.check_with_clock(&alice, "FLOW.CREATE", || 0),
        Err(Refusal::NoPerm(_))
    ));
    Ok(())
}
