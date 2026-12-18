use std::time::{Duration, Instant};

use wf_application::authorization::{Credential, Session, User, Users, parse_rule};

use super::{Keep, Refused, Sessions};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const TTL: Duration = Duration::from_secs(300);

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
        Credential::Open(session) | Credential::Hash(_, session) => Ok(session),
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
    let (_outcome, leads) = sessions.join(tag);
    assert!(leads);
    sessions.land(&tag, &Ok(alice.clone()), start);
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
    sessions.land(&tag, &Ok(session(b"alice")?), start);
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
    sessions.land(&tag, &Ok(session(b"alice")?), start);
    assert_eq!(sessions.kept(&tag, start, |_| false), None);
    assert_eq!(sessions.len(), 0);

    // One whose time ended is dropped without being asked about.
    sessions.land(&tag, &Ok(session(b"alice")?), start);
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
    sessions.land(&a, &Ok(session(b"a")?), start);
    sessions.land(&b, &Ok(session(b"b")?), start + second);
    // Both live: the older one goes.
    sessions.land(&c, &Ok(session(b"c")?), start + second * 2);
    assert_eq!(sessions.len(), 2);
    assert_eq!(sessions.kept(&a, start + second * 2, holds), None);
    assert!(sessions.kept(&b, start + second * 2, holds).is_some());
    assert!(sessions.kept(&c, start + second * 2, holds).is_some());
    // `b` ended by now: it goes, and `c` stays though it is the older live one.
    let late = start + second + TTL;
    sessions.land(&d, &Ok(session(b"d")?), late);
    assert_eq!(sessions.len(), 2);
    assert!(sessions.kept(&c, late, holds).is_some());
    assert!(sessions.kept(&d, late, holds).is_some());
    // Signing in again with kept credentials takes no one's place.
    sessions.land(&d, &Ok(session(b"d")?), late);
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
        sessions.land(&tag, &Err(refused), start);
        assert_eq!(sessions.kept(&tag, start, holds), None);
    }
    assert_eq!(sessions.len(), 0);
    Ok(())
}

#[test]
fn requests_that_arrive_together_share_one_sign_in() -> TestResult {
    let sessions = keeping(8)?;
    let (tag, other) = (
        sessions.tag(b"alice", b"secret"),
        sessions.tag(b"bob", b"secret"),
    );
    let (mut first, leads) = sessions.join(tag);
    assert!(leads, "the first leads");
    let (mut second, leads) = sessions.join(tag);
    assert!(!leads, "the second waits for it");
    let (mut apart, leads) = sessions.join(other);
    assert!(leads, "other credentials sign in on their own");
    assert!(first.try_recv().is_err());

    let alice = session(b"alice")?;
    sessions.land(&tag, &Ok(alice.clone()), Instant::now());
    assert_eq!(first.try_recv()?, Ok(alice.clone()));
    assert_eq!(second.try_recv()?, Ok(alice));
    assert!(
        apart.try_recv().is_err(),
        "the other sign-in is still under way"
    );
    sessions.land(&other, &Err(Refused::Unauthenticated), Instant::now());
    assert_eq!(apart.try_recv()?, Err(Refused::Unauthenticated));

    // The sign-in over, the next request leads a new one.
    let (_next, leads) = sessions.join(tag);
    assert!(leads);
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
        let (mut first, _) = sessions.join(tag);
        let (mut second, leads) = sessions.join(tag);
        assert!(!leads);
        let alice = session(b"alice")?;
        sessions.land(&tag, &Ok(alice.clone()), start);
        assert_eq!(first.try_recv()?, Ok(alice.clone()));
        assert_eq!(second.try_recv()?, Ok(alice));
        assert_eq!(sessions.kept(&tag, start, holds), None);
        assert_eq!(sessions.len(), 0);
    }
    Ok(())
}
