use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use wf_api_http::server::{Keep, Settings};

use super::{HttpSettings, http};
use crate::settings::{FLAGS, ignored};

const ON: (&str, &str) = ("FERRICSTORE_HTTP_ENABLED", "true");
const TLS: &str = "FERRICSTORE_HTTP_TLS_ENABLED";
const CERT: &str = "FERRICSTORE_HTTP_TLS_CERT_FILE";
const KEY: &str = "FERRICSTORE_HTTP_TLS_KEY_FILE";
const CONSOLE: &str = "FERRICSTORE_HTTP_CONSOLE_ENABLED";
const HOSTS: &str = "FERRICSTORE_HTTP_ALLOWED_HOSTS";

fn given(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect()
}

#[test]
fn the_listener_is_off_unless_switched_on() -> Result<(), String> {
    assert_eq!(http(&given(&[]))?, None);
    assert_eq!(
        http(&given(&[("FERRICSTORE_HTTP_ENABLED", "false")]))?,
        None
    );
    // An Elixir node's configuration may carry the port without the switch.
    assert_eq!(http(&given(&[("FERRICSTORE_HTTP_PORT", "9090")]))?, None);
    Ok(())
}

#[test]
fn switched_on_it_takes_ferricstore_http_s_defaults_on_the_loopback_address() -> Result<(), String>
{
    assert_eq!(
        http(&given(&[ON]))?,
        Some(HttpSettings {
            host: "127.0.0.1".to_owned(),
            port: 8080,
            tls: None,
            limits: Settings::default(),
        })
    );
    Ok(())
}

#[test]
fn every_setting_given_is_taken() -> Result<(), String> {
    let asked = http(&given(&[
        ON,
        ("FERRICSTORE_HTTP_BIND", "0.0.0.0"),
        ("FERRICSTORE_HTTP_PORT", "0"),
        ("FERRICSTORE_HTTP_MAX_BODY_BYTES", "2048"),
        ("FERRICSTORE_HTTP_MAX_BATCH_COMMANDS", "7"),
        ("FERRICSTORE_HTTP_REQUEST_TIMEOUT_MS", "1500"),
        ("FERRICSTORE_HTTP_MAX_CONNECTIONS", "11"),
        ("FERRICSTORE_HTTP_MAX_IN_FLIGHT_REQUESTS", "5"),
        ("FERRICSTORE_HTTP_IDLE_TIMEOUT_MS", "2500"),
        ("FERRICSTORE_HTTP_HEADER_TIMEOUT_MS", "750"),
        ("FERRICSTORE_HTTP_MAX_KEEPALIVE_REQUESTS", "3"),
        ("FERRICSTORE_HTTP_AUTH_CACHE_ENABLED", "yes"),
        ("FERRICSTORE_HTTP_AUTH_CACHE_TTL_MS", "1234"),
        ("FERRICSTORE_HTTP_AUTH_CACHE_MAX_ENTRIES", "4321"),
    ]))?;
    assert_eq!(
        asked,
        Some(HttpSettings {
            host: "0.0.0.0".to_owned(),
            port: 0,
            tls: None,
            limits: Settings {
                max_body_bytes: 2_048,
                max_batch_commands: 7,
                request_timeout: Duration::from_millis(1_500),
                max_connections: 11,
                max_in_flight: 5,
                idle_timeout: Duration::from_millis(2_500),
                header_timeout: Duration::from_millis(750),
                max_keepalive_requests: 3,
                sessions: Some(Keep {
                    ttl: Duration::from_millis(1_234),
                    max_entries: 4_321,
                }),
                ..Settings::default()
            },
        })
    );
    Ok(())
}

#[test]
fn the_kept_sessions_can_be_switched_off() -> Result<(), String> {
    let asked = http(&given(&[
        ON,
        ("FERRICSTORE_HTTP_AUTH_CACHE_ENABLED", "false"),
        ("FERRICSTORE_HTTP_AUTH_CACHE_TTL_MS", "1234"),
    ]))?;
    assert_eq!(asked.map(|http| http.limits.sessions), Some(None));
    Ok(())
}

#[test]
fn the_console_is_served_only_when_asked_for() -> Result<(), String> {
    let console = |pairs: &[(&str, &str)]| {
        http(&given(pairs)).map(|http| http.map(|http| http.limits.console))
    };
    assert_eq!(console(&[ON])?, Some(false));
    assert_eq!(console(&[ON, (CONSOLE, "true")])?, Some(true));
    assert_eq!(console(&[ON, (CONSOLE, "false")])?, Some(false));
    // With the listener off nothing serves it: the switch is unread, as
    // the listener's other settings are.
    assert_eq!(console(&[(CONSOLE, "true")])?, None);
    assert_eq!(console(&[(CONSOLE, "perhaps")])?, None);
    Ok(())
}

#[test]
fn the_names_a_page_may_reach_the_listener_under_are_a_list() -> Result<(), String> {
    let hosts = |pairs: &[(&str, &str)]| {
        http(&given(pairs)).map(|http| http.map(|http| http.limits.allowed_hosts))
    };
    assert_eq!(hosts(&[ON])?, Some(Vec::new()));
    assert_eq!(hosts(&[ON, (HOSTS, " ")])?, Some(Vec::new()));
    assert_eq!(
        hosts(&[ON, (HOSTS, " db.example.com, Console_1.internal ,,node-2 ")])?,
        Some(vec![
            "db.example.com".to_owned(),
            "Console_1.internal".to_owned(),
            "node-2".to_owned(),
        ])
    );
    Ok(())
}

/// A name with a port, a scheme or a pattern would never be a request's
/// host: it is refused at start, not left to match nothing.
#[test]
fn a_host_given_as_more_than_its_name_is_refused() {
    for value in [
        "db.example.com:8080",
        "http://db.example.com",
        "db example.com",
        "db.example.com/console",
        "*.example.com",
        "[::1]",
        "db.example.com,:8080",
    ] {
        let refused = http(&given(&[ON, (HOSTS, value)]));
        assert!(
            matches!(&refused, Err(message) if message.contains(HOSTS)),
            "{value}: {refused:?}"
        );
    }
}

#[test]
fn tls_takes_its_switch_and_both_files() -> Result<(), String> {
    let files = [(CERT, "/etc/tls/cert.pem"), (KEY, "/etc/tls/key.pem")];
    let asked = http(&given(&[ON, (TLS, "true"), files[0], files[1]]))?;
    assert_eq!(
        asked.and_then(|http| http.tls),
        Some((
            PathBuf::from("/etc/tls/cert.pem"),
            PathBuf::from("/etc/tls/key.pem")
        ))
    );
    // Switched off by name, the files are not used: plaintext was asked for.
    let plain = http(&given(&[ON, (TLS, "false"), files[0], files[1]]))?;
    assert_eq!(plain.map(|http| http.tls), Some(None));
    Ok(())
}

/// A node does not fall back to plaintext unasked.
#[test]
fn tls_asked_for_in_part_is_refused() {
    let needs_files = format!("{TLS} needs {CERT} and {KEY}");
    for (pairs, error) in [
        (vec![ON, (TLS, "true")], needs_files.clone()),
        (
            vec![ON, (TLS, "true"), (CERT, "/etc/tls/cert.pem")],
            needs_files.clone(),
        ),
        (
            vec![ON, (TLS, "true"), (KEY, "/etc/tls/key.pem")],
            needs_files,
        ),
        (
            vec![ON, (CERT, "/etc/tls/cert.pem"), (KEY, "/etc/tls/key.pem")],
            format!("{CERT} needs {TLS}"),
        ),
        (
            vec![ON, (KEY, "/etc/tls/key.pem")],
            format!("{KEY} needs {TLS}"),
        ),
    ] {
        assert_eq!(http(&given(&pairs)), Err(error), "{pairs:?}");
    }
}

#[test]
fn a_value_that_is_not_one_names_its_setting() {
    for (name, value) in [
        ("FERRICSTORE_HTTP_ENABLED", "maybe"),
        ("FERRICSTORE_HTTP_PORT", "http"),
        ("FERRICSTORE_HTTP_PORT", "70000"),
        ("FERRICSTORE_HTTP_MAX_BODY_BYTES", "0"),
        ("FERRICSTORE_HTTP_MAX_BATCH_COMMANDS", "-1"),
        ("FERRICSTORE_HTTP_REQUEST_TIMEOUT_MS", "soon"),
        ("FERRICSTORE_HTTP_MAX_CONNECTIONS", "0"),
        ("FERRICSTORE_HTTP_MAX_IN_FLIGHT_REQUESTS", "many"),
        ("FERRICSTORE_HTTP_IDLE_TIMEOUT_MS", "0"),
        ("FERRICSTORE_HTTP_HEADER_TIMEOUT_MS", "1.5"),
        ("FERRICSTORE_HTTP_MAX_KEEPALIVE_REQUESTS", "0"),
        ("FERRICSTORE_HTTP_AUTH_CACHE_ENABLED", "2"),
        ("FERRICSTORE_HTTP_AUTH_CACHE_TTL_MS", "0"),
        ("FERRICSTORE_HTTP_AUTH_CACHE_MAX_ENTRIES", "none"),
        ("FERRICSTORE_HTTP_TLS_ENABLED", "tls"),
        (CONSOLE, "perhaps"),
    ] {
        let refused = http(&given(&[ON, (name, value)]));
        assert!(
            matches!(&refused, Err(message) if message.contains(name)),
            "{name}={value}: {refused:?}"
        );
    }
}

#[test]
fn every_setting_has_a_flag_and_none_is_named_as_unread() {
    let flags = [
        ("--http-enabled", "FERRICSTORE_HTTP_ENABLED"),
        ("--http-bind", "FERRICSTORE_HTTP_BIND"),
        ("--http-port", "FERRICSTORE_HTTP_PORT"),
        ("--http-max-body-bytes", "FERRICSTORE_HTTP_MAX_BODY_BYTES"),
        (
            "--http-max-batch-commands",
            "FERRICSTORE_HTTP_MAX_BATCH_COMMANDS",
        ),
        (
            "--http-request-timeout-ms",
            "FERRICSTORE_HTTP_REQUEST_TIMEOUT_MS",
        ),
        ("--http-max-connections", "FERRICSTORE_HTTP_MAX_CONNECTIONS"),
        (
            "--http-max-in-flight",
            "FERRICSTORE_HTTP_MAX_IN_FLIGHT_REQUESTS",
        ),
        ("--http-idle-timeout-ms", "FERRICSTORE_HTTP_IDLE_TIMEOUT_MS"),
        (
            "--http-header-timeout-ms",
            "FERRICSTORE_HTTP_HEADER_TIMEOUT_MS",
        ),
        (
            "--http-max-keepalive-requests",
            "FERRICSTORE_HTTP_MAX_KEEPALIVE_REQUESTS",
        ),
        (
            "--http-auth-cache-enabled",
            "FERRICSTORE_HTTP_AUTH_CACHE_ENABLED",
        ),
        (
            "--http-auth-cache-ttl-ms",
            "FERRICSTORE_HTTP_AUTH_CACHE_TTL_MS",
        ),
        (
            "--http-auth-cache-max-entries",
            "FERRICSTORE_HTTP_AUTH_CACHE_MAX_ENTRIES",
        ),
        ("--http-tls-enabled", TLS),
        ("--http-tls-cert-file", CERT),
        ("--http-tls-key-file", KEY),
        ("--http-console-enabled", CONSOLE),
        ("--http-allowed-hosts", HOSTS),
    ];
    for (flag, name) in flags {
        assert!(FLAGS.contains(&(flag, name)), "{flag}");
    }
    let all: Vec<_> = flags.iter().map(|(_, name)| (*name, "1")).collect();
    assert_eq!(ignored(&given(&all)), Vec::<String>::new());
}
