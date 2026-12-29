use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use wf_application::authorization::{Credential, Session, User, Users, parse_rule};

use super::{Keep, Refused, Sessions};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const TTL: Duration = Duration::from_secs(300);

fn peer(last: u8) -> IpAddr {
    IpAddr::from([10, 0, 0, last])
}

fn keeping(max_entries: usize) -> Result<Sessions, String> {
    Sessions::new(Some(Keep {
        ttl: TTL,
        max_entries,
    }))
}

/// A kept session that still holds.
fn holds(_session: &mut Session) -> bool {
    true
}

/// The session of a user named `name`, who has no password.
fn session(name: &[u8]) -> TestResult<Session> {
    let users = Users::default();
    let mut user = User::default();
    user.apply(&[parse_rule(b"on")?, parse_rule(b"nopass")?])?;
    users.put(name, Some(user));
    match users.credential(name, 0) {
        Credential::Open(session)
        | Credential::Hash(_, session)
        | Credential::Digest(_, session) => Ok(session),
        Credential::Refused => Err("the user is not active".into()),
    }
}

#[test]
fn a_tag_names_the_credentials_under_the_listener_s_own_key() -> TestResult {
    let sessions = keeping(8)?;
    assert_eq!(
        sessions.tag(b"alice", b"secret"),
        sessions.tag(b"alice", b"secret")
    );
    assert_ne!(
        sessions.tag(b"alice", b"secret"),
        sessions.tag(b"alice", b"other")
    );
    assert_ne!(
        sessions.tag(b"alice", b"secret"),
        sessions.tag(b"bob", b"secret")
    );
    // Where the user ends and the password starts is part of it.
    assert_ne!(sessions.tag(b"ab", b"c"), sessions.tag(b"a", b"bc"));
    assert_ne!(sessions.tag(b"a", b""), sessions.tag(b"", b"a"));
    // Another listener's key gives other tags.
    assert_ne!(
        sessions.tag(b"alice", b"secret"),
        keeping(8)?.tag(b"alice", b"secret")
    );
    Ok(())
}

#[test]
fn a_session_is_given_until_its_time_ends() -> TestResult {
    let sessions = keeping(8)?;
    let (tag, start) = (sessions.tag(b"alice", b"secret"), Instant::now());
    assert_eq!(sessions.kept(&tag, start, holds), None);
    let alice = session(b"alice")?;
    let (_outcome, leads) = sessions.join(peer(1), tag);
    assert!(leads);
    sessions.land(peer(1), &tag, &Ok(alice.clone()), None, start);
    let last = start + TTL.saturating_sub(Duration::from_millis(1));
    assert_eq!(sessions.kept(&tag, last, holds), Some(alice));
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions.kept(&tag, start + TTL, holds), None);
    assert_eq!(sessions.len(), 0, "an ended session is dropped");
    Ok(())
}

#[test]
fn a_kept_session_is_checked_as_it_is_given() -> TestResult {
    let sessions = keeping(8)?;
    let (tag, start) = (sessions.tag(b"alice", b"secret"), Instant::now());
    sessions.land(peer(1), &tag, &Ok(session(b"alice")?), None, start);
    // Brought up to date in place, it keeps its time.
    let later = session(b"alice-later")?;
    let given = sessions.kept(&tag, start, |kept| {
        *kept = later.clone();
        true
    });
    assert_eq!(given, Some(later.clone()));
    let soon = start + Duration::from_secs(1);
    assert_eq!(sessions.kept(&tag, soon, holds), Some(later));
    assert_eq!(
        sessions.kept(&tag, start + TTL, holds),
        None,
        "its time did not start again"
    );

    // One that no longer holds is dropped.
    sessions.land(peer(1), &tag, &Ok(session(b"alice")?), None, start);
    assert_eq!(sessions.kept(&tag, start, |_| false), None);
    assert_eq!(sessions.len(), 0);

    // One whose time ended is dropped without being asked about.
    sessions.land(peer(1), &tag, &Ok(session(b"alice")?), None, start);
    let mut asked = false;
    let given = sessions.kept(&tag, start + TTL, |_| {
        asked = true;
        true
    });
    assert_eq!((given, asked, sessions.len()), (None, false, 0));
    Ok(())
}

#[test]
fn past_the_count_ended_sessions_go_and_then_the_one_closest_to_its_end() -> TestResult {
    let sessions = keeping(2)?;
    let start = Instant::now();
    let second = Duration::from_secs(1);
    let [a, b, c, d] = [b"a", b"b", b"c", b"d"].map(|user| sessions.tag(user, b""));
    sessions.land(peer(1), &a, &Ok(session(b"a")?), None, start);
    sessions.land(peer(1), &b, &Ok(session(b"b")?), None, start + second);
    // Both live: the older one goes.
    sessions.land(peer(1), &c, &Ok(session(b"c")?), None, start + second * 2);
    assert_eq!(sessions.len(), 2);
    assert_eq!(sessions.kept(&a, start + second * 2, holds), None);
    assert!(sessions.kept(&b, start + second * 2, holds).is_some());
    assert!(sessions.kept(&c, start + second * 2, holds).is_some());
    // `b` ended by now: it goes, and `c` stays though it is the older live one.
    let late = start + second + TTL;
    sessions.land(peer(1), &d, &Ok(session(b"d")?), None, late);
    assert_eq!(sessions.len(), 2);
    assert!(sessions.kept(&c, late, holds).is_some());
    assert!(sessions.kept(&d, late, holds).is_some());
    // Signing in again with kept credentials takes no one's place.
    sessions.land(peer(1), &d, &Ok(session(b"d")?), None, late);
    assert!(sessions.kept(&c, late, holds).is_some());
    Ok(())
}

#[test]
fn a_failed_sign_in_is_never_kept() -> TestResult {
    let sessions = keeping(8)?;
    let (tag, start) = (sessions.tag(b"alice", b"wrong"), Instant::now());
    for refused in [
        Refused::Unauthenticated,
        Refused::RateLimited(1_000),
        Refused::Unavailable,
    ] {
        sessions.land(peer(1), &tag, &Err(refused), None, start);
        assert_eq!(sessions.kept(&tag, start, holds), None);
    }
    assert_eq!(sessions.len(), 0);
    Ok(())
}

#[test]
fn requests_that_arrive_together_share_one_sign_in_per_peer() -> TestResult {
    let sessions = keeping(8)?;
    let (tag, other) = (
        sessions.tag(b"alice", b"secret"),
        sessions.tag(b"bob", b"secret"),
    );
    let (mut first, leads) = sessions.join(peer(1), tag);
    assert!(leads, "the first leads");
    let (mut second, leads) = sessions.join(peer(1), tag);
    assert!(!leads, "the second from the same peer waits for it");
    let (mut other_peer, leads) = sessions.join(peer(2), tag);
    assert!(leads, "another peer leads its own sign-in flight");
    let (mut apart, leads) = sessions.join(peer(1), other);
    assert!(leads, "other credentials sign in on their own");
    assert!(first.try_recv().is_err());

    let alice = session(b"alice")?;
    sessions.land(
        peer(1),
        &tag,
        &Err(Refused::RateLimited(5_000)),
        None,
        Instant::now(),
    );
    assert_eq!(first.try_recv()?, Err(Refused::RateLimited(5_000)));
    assert_eq!(second.try_recv()?, Err(Refused::RateLimited(5_000)));
    assert!(
        other_peer.try_recv().is_err(),
        "peer 1's refusal must not poison peer 2's flight"
    );
    sessions.land(peer(2), &tag, &Ok(alice.clone()), None, Instant::now());
    assert_eq!(other_peer.try_recv()?, Ok(alice));
    assert!(
        apart.try_recv().is_err(),
        "the other sign-in is still under way"
    );
    sessions.land(
        peer(1),
        &other,
        &Err(Refused::Unauthenticated),
        None,
        Instant::now(),
    );
    assert_eq!(apart.try_recv()?, Err(Refused::Unauthenticated));

    // The sign-in over, the next request leads a new one.
    let (_next, leads) = sessions.join(peer(1), tag);
    assert!(leads);
    Ok(())
}

#[test]
fn unchanged_auth_generation_serves_from_read_lock_without_calling_holds() -> TestResult {
    let sessions = keeping(8)?;
    let (tag, start) = (sessions.tag(b"alice", b"secret"), Instant::now());
    let alice = session(b"alice")?;
    let auth_gen = AtomicU64::new(7);
    let checks = AtomicUsize::new(0);
    sessions.land(peer(1), &tag, &Ok(alice.clone()), Some(7), start);

    // Matching generation serves directly under the shard read lock.
    for _ in 0..5 {
        let got = sessions.kept_checked(
            &tag,
            start,
            || Some(auth_gen.load(Ordering::Acquire)),
            |_| {
                checks.fetch_add(1, Ordering::SeqCst);
                true
            },
        );
        assert_eq!(got, Some(alice.clone()));
    }
    assert_eq!(checks.load(Ordering::SeqCst), 0);

    // Bumping generation forces re-validation and refreshes cached generation.
    auth_gen.store(8, Ordering::Release);
    let got = sessions.kept_checked(
        &tag,
        start,
        || Some(auth_gen.load(Ordering::Acquire)),
        |_| {
            checks.fetch_add(1, Ordering::SeqCst);
            true
        },
    );
    assert_eq!(got, Some(alice.clone()));
    assert_eq!(checks.load(Ordering::SeqCst), 1);

    // Subsequent hits at generation 8 skip `holds` again.
    let got = sessions.kept_checked(
        &tag,
        start,
        || Some(auth_gen.load(Ordering::Acquire)),
        |_| {
            checks.fetch_add(1, Ordering::SeqCst);
            true
        },
    );
    assert_eq!(got, Some(alice));
    assert_eq!(checks.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
fn without_keeping_nothing_is_kept_and_sign_ins_are_still_shared() -> TestResult {
    for keep in [
        None,
        Some(Keep {
            ttl: TTL,
            max_entries: 0,
        }),
        Some(Keep {
            ttl: Duration::ZERO,
            max_entries: 8,
        }),
    ] {
        let sessions = Sessions::new(keep)?;
        let (tag, start) = (sessions.tag(b"alice", b"secret"), Instant::now());
        let (mut first, _) = sessions.join(peer(1), tag);
        let (mut second, leads) = sessions.join(peer(1), tag);
        assert!(!leads);
        let alice = session(b"alice")?;
        sessions.land(peer(1), &tag, &Ok(alice.clone()), None, start);
        assert_eq!(first.try_recv()?, Ok(alice.clone()));
        assert_eq!(second.try_recv()?, Ok(alice));
        assert_eq!(sessions.kept(&tag, start, holds), None);
        assert_eq!(sessions.len(), 0);
    }
    Ok(())
}
