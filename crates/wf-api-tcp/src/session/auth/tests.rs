//! Protected mode (Elixir's `check_protected_mode`): while it is on and no
//! enabled user has a password, a client on another host is turned away;
//! one on this host is served.

use std::net::IpAddr;

use super::protected_refuses;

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
