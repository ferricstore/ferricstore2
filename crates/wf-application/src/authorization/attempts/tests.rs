use std::net::IpAddr;
use std::sync::PoisonError;
use std::time::{Duration, Instant};

use super::{Limiter, MAX_ATTEMPTS, MAX_ENTRIES, WINDOW, protected_refuses};

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[test]
fn protected_mode_turns_away_other_hosts_while_no_user_has_a_password() -> TestResult {
    let other: IpAddr = "10.0.0.7".parse()?;
    assert!(protected_refuses(true, other, false));
    assert!(!protected_refuses(true, other, true), "a password is set");
    assert!(
        !protected_refuses(false, other, false),
        "protected mode off"
    );
    for local in ["127.0.0.1", "127.0.0.2", "::1", "::ffff:127.0.0.1"] {
        assert!(!protected_refuses(true, local.parse()?, false), "{local}");
    }
    Ok(())
}

#[test]
fn limiter_enforces_attempts_per_peer_and_user_and_prunes_on_success() -> TestResult {
    let limiter = Limiter::default();
    let now = Instant::now();
    let peer_a: IpAddr = "10.0.0.1".parse()?;
    let peer_b: IpAddr = "10.0.0.2".parse()?;

    for attempt in 0..MAX_ATTEMPTS {
        assert!(
            limiter.permit(peer_a, b"alice", now).is_ok(),
            "attempt {attempt} should pass"
        );
    }
    let denied = limiter.permit(peer_a, b"alice", now);
    assert!(denied.is_err(), "11th attempt must be rate-limited");

    // Different user on same peer and same user on different peer stay unaffected.
    let bob = limiter.permit(peer_a, b"bob", now).map_err(wait)?;
    let elsewhere = limiter.permit(peer_b, b"alice", now).map_err(wait)?;

    // An attempt that succeeds clears its address and user, however many
    // were counted: Bob's next attempt names the same two.
    let again = limiter.permit(peer_a, b"bob", now).map_err(wait)?;
    assert_eq!(again, bob);
    let other = limiter.permit(peer_b, b"bob", now).map_err(wait)?;
    assert_ne!(other, bob, "another address is another count");
    limiter.success(other);

    let alice = elsewhere;
    assert_ne!(alice, bob, "another user is another count");
    limiter.success(alice);
    limiter.success(bob);
    assert_eq!(kept(&limiter), 1, "only the refused one is still counted");

    // A success as the refused user at that address clears it too: the
    // token of an earlier attempt names the same count.
    let first = Limiter::default();
    let token = first.permit(peer_a, b"alice", now).map_err(wait)?;
    for _ in 1..MAX_ATTEMPTS {
        assert!(first.permit(peer_a, b"alice", now).is_ok());
    }
    assert!(first.permit(peer_a, b"alice", now).is_err());
    first.success(token);
    assert!(
        first.permit(peer_a, b"alice", now).is_ok(),
        "success clears rate limit"
    );
    first.success(token);

    let state = first
        .attempts
        .read()
        .unwrap_or_else(PoisonError::into_inner);
    assert_eq!(state.entries, 0);
    assert_eq!(first.active_entries(), 0);
    assert!(state.by_peer.is_empty(), "empty peer maps must be pruned");
    Ok(())
}

/// A refusal where none is expected, as an error a test can return.
fn wait(ms: u64) -> String {
    format!("refused for {ms} ms")
}

#[test]
fn a_refusal_names_the_wait_and_the_window_ends() -> TestResult {
    let limiter = Limiter::default();
    let start = Instant::now();
    let peer: IpAddr = "10.0.0.1".parse()?;
    for _ in 0..MAX_ATTEMPTS {
        assert!(limiter.permit(peer, b"alice", start).is_ok());
    }
    let later = start + Duration::from_secs(20);
    assert_eq!(limiter.permit(peer, b"alice", later).err(), Some(40_000));
    let last = start + WINDOW.saturating_sub(Duration::from_millis(1));
    assert_eq!(limiter.permit(peer, b"alice", last).err(), Some(1));
    // The window over, the count starts again.
    let after = start + WINDOW;
    for _ in 0..MAX_ATTEMPTS {
        assert!(limiter.permit(peer, b"alice", after).is_ok());
    }
    assert_eq!(limiter.permit(peer, b"alice", after).err(), Some(60_000));
    Ok(())
}

/// How many windows `limiter` keeps.
fn kept(limiter: &Limiter) -> usize {
    limiter
        .attempts
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .entries
}

#[test]
fn ended_windows_are_forgotten_once_too_many_are_kept() -> TestResult {
    let limiter = Limiter::default();
    let start = Instant::now();
    for index in 0..MAX_ENTRIES {
        let peer = IpAddr::from(u32::try_from(index)?.to_be_bytes());
        assert!(limiter.permit(peer, b"u", start).is_ok());
    }
    assert_eq!(kept(&limiter), MAX_ENTRIES);
    // Past the window, the next attempt forgets the ended ones.
    let fresh: IpAddr = "192.0.2.1".parse()?;
    assert!(limiter.permit(fresh, b"v", start + WINDOW).is_ok());
    assert_eq!(kept(&limiter), 1);
    Ok(())
}

/// What a stranger can make the limiter hold is fixed: a name of any
/// length costs what a short one does (review of ADR-038, F1).
#[test]
fn what_is_kept_for_an_attempt_does_not_grow_with_the_name() -> TestResult {
    let limiter = Limiter::default();
    let now = Instant::now();
    let peer: IpAddr = "10.0.0.1".parse()?;
    let attempts = 100_usize;
    for index in 0..attempts {
        let mut name = vec![b'u'; 60_000];
        name.extend_from_slice(&index.to_be_bytes());
        assert!(limiter.permit(peer, &name, now).is_ok());
    }
    assert_eq!(kept(&limiter), attempts, "each name has a count of its own");
    let held = limiter.held_bytes();
    assert!(
        held <= attempts * 64,
        "{attempts} attempts hold {held} bytes of what their users sent"
    );
    Ok(())
}

/// More windows begun within one window than the limiter keeps: the
/// oldest go, so it never holds more (review of ADR-038, F1).
#[test]
fn the_limiter_never_keeps_more_windows_than_its_most() -> TestResult {
    let limiter = Limiter::default();
    let start = Instant::now();
    let at = |index: usize| -> Result<Instant, std::num::TryFromIntError> {
        Ok(start + Duration::from_micros(u64::try_from(index)?))
    };
    let peer = |index: usize| -> Result<IpAddr, std::num::TryFromIntError> {
        Ok(IpAddr::from(u32::try_from(index)?.to_be_bytes()))
    };
    // The first and the last address use up their attempts.
    let (oldest, newest) = (peer(0)?, peer(MAX_ENTRIES - 1)?);
    for _ in 0..MAX_ATTEMPTS {
        assert!(limiter.permit(oldest, b"u", at(0)?).is_ok());
    }
    for index in 1..MAX_ENTRIES - 1 {
        assert!(limiter.permit(peer(index)?, b"u", at(index)?).is_ok());
    }
    for _ in 0..MAX_ATTEMPTS {
        assert!(limiter.permit(newest, b"u", at(MAX_ENTRIES - 1)?).is_ok());
    }
    assert_eq!(kept(&limiter), MAX_ENTRIES);
    // All within one window: nothing has ended, and more come.
    for index in MAX_ENTRIES..MAX_ENTRIES + 500 {
        assert!(limiter.permit(peer(index)?, b"u", at(index)?).is_ok());
        assert!(kept(&limiter) <= MAX_ENTRIES, "{} kept", kept(&limiter));
    }
    let now = at(MAX_ENTRIES + 500)?;
    assert!(
        limiter.permit(newest, b"u", now).is_err(),
        "a window begun lately is still counted"
    );
    assert!(
        limiter.permit(oldest, b"u", now).is_ok(),
        "the oldest windows were forgotten"
    );
    Ok(())
}

/// A sign-in the node could not check told its client nothing: taken
/// back, it is no attempt.
#[test]
fn an_attempt_taken_back_is_not_counted() -> TestResult {
    let limiter = Limiter::default();
    let now = Instant::now();
    let peer: IpAddr = "10.0.0.1".parse()?;
    for _ in 0..MAX_ATTEMPTS.saturating_mul(2) {
        let attempt = limiter.permit(peer, b"alice", now).map_err(wait)?;
        limiter.undo(attempt);
    }
    assert_eq!(kept(&limiter), 0, "nothing is kept of them");
    // The ones that were checked stay counted.
    let first = limiter.permit(peer, b"alice", now).map_err(wait)?;
    for _ in 1..MAX_ATTEMPTS {
        assert!(limiter.permit(peer, b"alice", now).is_ok());
    }
    assert!(limiter.permit(peer, b"alice", now).is_err());
    limiter.undo(first);
    assert!(
        limiter.permit(peer, b"alice", now).is_ok(),
        "one was taken back"
    );
    assert!(limiter.permit(peer, b"alice", now).is_err());
    // A refused attempt was never counted, and its window is not lengthened.
    assert_eq!(kept(&limiter), 1);
    Ok(())
}
