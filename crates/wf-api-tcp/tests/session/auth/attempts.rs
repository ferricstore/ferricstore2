//! Sign-in attempts are counted in the node's one limiter (ADR-038), so
//! an attempt made on another port counts here and one made here counts
//! there.

use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use wf_application::authorization::attempts::{Limiter, MAX_ATTEMPTS};

use super::super::typed::{Typed, bin};
use super::super::{Client, TestResult};
use super::{COME_BACK, Guarded, STATUS_AUTH, auth, message, serving};

/// Where the tests' clients connect from.
const HERE: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

#[test]
fn attempts_are_counted_where_the_node_counts_them() -> TestResult {
    let counted = Arc::new(Limiter::default());
    // Another transport counted alice's attempts from this address.
    for _ in 0..MAX_ATTEMPTS {
        assert!(counted.permit(HERE, b"alice", Instant::now()).is_ok());
    }
    let (running, _guarded) = serving(Guarded::counting(Some(Arc::clone(&counted)))?)?;
    let mut client = Client::connect(&running)?;
    let (status, limited) = auth(&mut client, "alice", "secret")?;
    assert_eq!(status, STATUS_AUTH);
    let Typed::Bin(text) = message(&limited)? else {
        return Err("no message".into());
    };
    assert!(
        text.starts_with(b"ERR too many authentication attempts; retry after "),
        "{}",
        String::from_utf8_lossy(&text)
    );
    // And the attempts made here count for the other transport.
    for _ in 0..MAX_ATTEMPTS {
        assert_eq!(auth(&mut client, "bob", "wrong")?.0, STATUS_AUTH);
    }
    assert!(counted.permit(HERE, b"bob", Instant::now()).is_err());
    Ok(())
}

/// A sign-in the node could not check told its client nothing about the
/// password, so it is no attempt: a client that came back through an
/// overload is not locked out by it.
#[test]
fn a_sign_in_the_node_could_not_check_is_not_an_attempt() -> TestResult {
    let (running, guarded) = serving(Guarded::new()?)?;
    let mut client = Client::connect(&running)?;
    guarded.full.store(true, Ordering::SeqCst);
    for _ in 0..MAX_ATTEMPTS.saturating_mul(2) {
        let (status, refused) = auth(&mut client, "alice", "secret")?;
        assert_eq!(status, STATUS_AUTH);
        assert_eq!(message(&refused)?, bin(COME_BACK));
    }
    guarded.full.store(false, Ordering::SeqCst);
    assert_eq!(auth(&mut client, "alice", "secret")?, (0, bin("OK")));
    Ok(())
}
