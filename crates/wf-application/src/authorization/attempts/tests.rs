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
    assert!(limiter.permit(peer_a, b"bob", now).is_ok());
    assert!(limiter.permit(peer_b, b"alice", now).is_ok());

    limiter.success(peer_a, b"alice");
    assert!(
        limiter.permit(peer_a, b"alice", now).is_ok(),
        "success clears rate limit"
    );

    limiter.success(peer_a, b"alice");
    limiter.success(peer_a, b"bob");
    limiter.success(peer_b, b"alice");

    let state = limiter
        .attempts
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    assert_eq!(state.entries, 0);
    assert!(state.by_peer.is_empty(), "empty peer maps must be pruned");
    Ok(())
}

#[test]
fn a_refusal_names_the_wait_and_the_window_ends() -> TestResult {
    let limiter = Limiter::default();
    let start = Instant::now();
    let peer: IpAddr = "10.0.0.1".parse()?;
    for _ in 0..MAX_ATTEMPTS {
        assert_eq!(limiter.permit(peer, b"alice", start), Ok(()));
    }
    let later = start + Duration::from_secs(20);
    assert_eq!(limiter.permit(peer, b"alice", later), Err(40_000));
    let last = start + WINDOW.saturating_sub(Duration::from_millis(1));
    assert_eq!(limiter.permit(peer, b"alice", last), Err(1));
    // The window over, the count starts again.
    let after = start + WINDOW;
    for _ in 0..MAX_ATTEMPTS {
        assert_eq!(limiter.permit(peer, b"alice", after), Ok(()));
    }
    assert_eq!(limiter.permit(peer, b"alice", after), Err(60_000));
    Ok(())
}

#[test]
fn ended_windows_are_forgotten_once_too_many_are_kept() -> TestResult {
    let limiter = Limiter::default();
    let start = Instant::now();
    for index in 0..MAX_ENTRIES {
        let peer = IpAddr::from(u32::try_from(index)?.to_be_bytes());
        assert_eq!(limiter.permit(peer, b"u", start), Ok(()));
    }
    let entries = |limiter: &Limiter| {
        limiter
            .attempts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entries
    };
    assert_eq!(entries(&limiter), MAX_ENTRIES);
    let fresh: IpAddr = "192.0.2.1".parse()?;
    // Within the window every entry stays.
    assert_eq!(limiter.permit(fresh, b"u", start), Ok(()));
    assert_eq!(entries(&limiter), MAX_ENTRIES + 1);
    // Past it, the next attempt forgets the ended ones.
    assert_eq!(limiter.permit(fresh, b"v", start + WINDOW), Ok(()));
    assert_eq!(entries(&limiter), 1);
    Ok(())
}
