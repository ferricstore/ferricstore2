use std::net::IpAddr;
use std::time::Duration;

use wf_application::authorization::attempts::PROTECTED;

use super::{ClientRules, Settings, TLS_REQUIRED};

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[test]
fn the_defaults_are_ferricstore_http_s() {
    let settings = Settings::default();
    assert_eq!(settings.max_body_bytes, 1_048_576);
    assert_eq!(settings.max_batch_commands, 1_000);
    assert_eq!(settings.request_timeout, Duration::from_secs(30));
    assert_eq!(
        (settings.max_connections, settings.max_in_flight),
        (1_024, 1_024)
    );
    assert_eq!(settings.idle_timeout, Duration::from_secs(60));
    assert_eq!(settings.header_timeout, Duration::from_secs(5));
    assert_eq!(settings.max_keepalive_requests, 1_000);
    assert_eq!(
        settings.sessions.map(|keep| (keep.ttl, keep.max_entries)),
        Some((Duration::from_secs(300), 10_000))
    );
    assert_eq!(settings.clients, ClientRules::default());
}

#[test]
fn protected_mode_turns_away_other_hosts_while_no_user_has_a_password() -> TestResult {
    let rules = ClientRules {
        protected_mode: true,
        require_tls: false,
    };
    let other: IpAddr = "10.0.0.7".parse()?;
    assert_eq!(rules.turns_away(false, other, || false), Some(PROTECTED));
    assert_eq!(rules.turns_away(true, other, || false), Some(PROTECTED));
    // Once a user has a password, everyone signs in.
    assert_eq!(rules.turns_away(false, other, || true), None);
    for local in ["127.0.0.1", "::1", "::ffff:127.0.0.1"] {
        assert_eq!(
            rules.turns_away(false, local.parse()?, || false),
            None,
            "{local}"
        );
    }
    assert_eq!(
        ClientRules::default().turns_away(false, other, || false),
        None
    );
    Ok(())
}

#[test]
fn required_tls_turns_away_other_hosts_on_a_plain_listener() -> TestResult {
    let rules = ClientRules {
        protected_mode: false,
        require_tls: true,
    };
    let other: IpAddr = "10.0.0.7".parse()?;
    assert_eq!(rules.turns_away(false, other, || true), Some(TLS_REQUIRED));
    assert_eq!(
        rules.turns_away(true, other, || true),
        None,
        "the listener has TLS"
    );
    for local in ["127.0.0.1", "::1", "::ffff:127.0.0.1"] {
        assert_eq!(
            rules.turns_away(false, local.parse()?, || true),
            None,
            "{local}"
        );
    }
    // Whether a user has a password is asked only when it decides.
    let mut asked = false;
    let turned = rules.turns_away(false, other, || {
        asked = true;
        true
    });
    assert_eq!((turned, asked), (Some(TLS_REQUIRED), false));
    Ok(())
}
