//! Protected mode (Elixir's `check_protected_mode`) and per-peer auth attempt
//! rate limiting tests.

use std::net::IpAddr;
use std::sync::PoisonError;

use super::{Limiter, MAX_ATTEMPTS, protected_refuses};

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
    let peer_a: IpAddr = "10.0.0.1".parse()?;
    let peer_b: IpAddr = "10.0.0.2".parse()?;

    for attempt in 0..MAX_ATTEMPTS {
        assert!(
            limiter.permit(peer_a, b"alice").is_ok(),
            "attempt {attempt} should pass"
        );
    }
    let denied = limiter.permit(peer_a, b"alice");
    assert!(denied.is_err(), "11th attempt must be rate-limited");

    // Different user on same peer and same user on different peer stay unaffected.
    assert!(limiter.permit(peer_a, b"bob").is_ok());
    assert!(limiter.permit(peer_b, b"alice").is_ok());

    limiter.success(peer_a, b"alice");
    assert!(
        limiter.permit(peer_a, b"alice").is_ok(),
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
