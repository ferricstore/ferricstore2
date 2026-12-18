use std::collections::BTreeMap;

use wf_api_http::server::{ClientRules, Settings};

use super::options;

fn settings(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect()
}

#[test]
fn the_listener_takes_the_connection_limit_and_health_port_given() -> Result<(), String> {
    let base = [("FERRICSTORE_DATA_DIR", "/tmp/unused")];
    let plain = options(&settings(&base), None)?;
    let info = plain.server_info((6388, None));
    assert_eq!((info.connections.max, info.health), (10_000, false));
    let mut given = base.to_vec();
    given.extend([
        ("FERRICSTORE_MAX_CONNECTIONS", "7"),
        ("FERRICSTORE_HEALTH_PORT", "6389"),
    ]);
    let info = options(&settings(&given), None)?.server_info((6388, None));
    assert_eq!((info.connections.max, info.health), (7, true));
    Ok(())
}

#[test]
fn the_http_listener_takes_the_node_s_answer_limit_client_rules_and_health() -> Result<(), String> {
    let given = [
        ("FERRICSTORE_DATA_DIR", "/tmp/unused"),
        ("FERRICSTORE_HTTP_ENABLED", "true"),
        ("FERRICSTORE_HTTP_MAX_BATCH_COMMANDS", "7"),
        ("FERRICSTORE_HTTP_ALLOWED_HOSTS", "db.example.com"),
        ("FERRICSTORE_NATIVE_MAX_RESPONSE_BYTES", "4096"),
        ("FERRICSTORE_NATIVE_TLS_PORT", "6390"),
        ("FERRICSTORE_NATIVE_TLS_CERT_FILE", "/tmp/unused/cert.pem"),
        ("FERRICSTORE_NATIVE_TLS_KEY_FILE", "/tmp/unused/key.pem"),
        ("FERRICSTORE_REQUIRE_TLS", "true"),
        ("FERRICSTORE_PROTECTED_MODE", "true"),
        ("FERRICSTORE_CLIENT_CLOCK", "true"),
        ("FERRICSTORE_HEALTH_PORT", "6389"),
    ];
    let asked = options(&settings(&given), None)?;
    let http = asked.http.as_ref().ok_or("no HTTP settings")?;
    let limits = asked.http_limits(http);
    assert_eq!(
        (limits.max_batch_commands, limits.max_response_bytes),
        (7, 4_096)
    );
    assert_eq!(limits.allowed_hosts, ["db.example.com"]);
    let clients = ClientRules {
        require_tls: true,
        protected_mode: true,
    };
    assert_eq!(
        (limits.clients, limits.client_clock, limits.health),
        (clients, true, true)
    );
    // Left alone, the node's own defaults.
    let base = [
        ("FERRICSTORE_DATA_DIR", "/tmp/unused"),
        ("FERRICSTORE_HTTP_ENABLED", "true"),
    ];
    let plain = options(&settings(&base), None)?;
    let http = plain.http.as_ref().ok_or("no HTTP settings")?;
    assert_eq!(plain.http_limits(http), Settings::default());
    Ok(())
}
