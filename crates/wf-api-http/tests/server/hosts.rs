//! The name a page reached the listener under (ADR-038). A page on another
//! site can point its own name at this listener (DNS rebinding): its
//! requests then carry an `Origin` that is their `Host`, as the console's
//! do. A listener without TLS therefore takes a page's request only under
//! an address or `localhost`, which nobody else can point here, or under a
//! name its settings allow. Through TLS the certificate has already said
//! whose name it is (`tls::a_page_reaches_a_tls_listener_under_any_name`).

use wf_api_http::server::Settings;

use super::client::{Answer, Client, DEFAULT, JSON};
use super::{Running, TestResult};

const PING: &[u8] = br#"{"commands":[["PING"]]}"#;

/// Posts a batch as a page opened at `scheme://host` does.
pub(crate) fn page<S>(client: &mut Client<S>, scheme: &str, host: &str) -> TestResult<Answer>
where
    S: std::io::Read + std::io::Write,
{
    let origin = format!("{scheme}://{host}");
    let headers = [
        ("Host", host),
        ("Origin", origin.as_str()),
        ("Authorization", DEFAULT),
        ("Content-Type", JSON),
    ];
    client.request("POST", "/v1/commands", &headers, PING)
}

#[test]
fn a_page_under_a_name_the_listener_does_not_know_is_refused() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    for host in [
        "attacker.example:8080",
        "attacker.example",
        "127.0.0.1.attacker.example:8080",
        "localhost.attacker.example",
        "localhost.",
        "test.local",
    ] {
        let answer = page(&mut client, "http", host)?;
        assert_eq!(answer.status, 403, "{host}: {}", answer.text());
        assert_eq!(answer.header("cache-control"), Some("no-store"));
        let error = &answer.json()?["error"];
        assert_eq!(error["code"], "forbidden", "{host}");
        // The answer says what lets the name in.
        assert!(
            error["message"]
                .as_str()
                .is_some_and(|text| text.contains("FERRICSTORE_HTTP_ALLOWED_HOSTS")),
            "{host}: {error}"
        );
    }
    assert!(running.node.asked().is_empty(), "nothing ran");
    Ok(())
}

#[test]
fn a_page_under_an_address_or_localhost_is_let_through() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    for host in [
        "127.0.0.1:8080",
        "127.0.0.1",
        "localhost:8080",
        "LocalHost",
        "[::1]:8080",
        "[2001:db8::7]",
        "10.1.2.3:65535",
    ] {
        let answer = page(&mut client, "http", host)?;
        assert_eq!(answer.status, 200, "{host}: {}", answer.text());
    }
    Ok(())
}

/// SDKs and scripts send no `Origin`: no page of another site is behind
/// them, whatever name they reached the listener under.
#[test]
fn a_request_from_no_page_is_not_asked_its_name() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    let headers = [
        ("Host", "db.internal.example:8080"),
        ("Authorization", DEFAULT),
        ("Content-Type", JSON),
    ];
    let answer = client.request("POST", "/v1/commands", &headers, PING)?;
    assert_eq!(answer.status, 200, "{}", answer.text());
    Ok(())
}

#[test]
fn a_name_the_settings_allow_is_let_through() -> TestResult {
    let running = Running::start(Settings {
        allowed_hosts: vec!["db.example.com".to_owned()],
        ..Settings::default()
    })?;
    let mut client = running.client()?;
    for host in ["db.example.com", "DB.Example.com:8080"] {
        let answer = page(&mut client, "http", host)?;
        assert_eq!(answer.status, 200, "{host}: {}", answer.text());
    }
    for host in ["db.example.com.attacker.example", "attacker.example"] {
        let answer = page(&mut client, "http", host)?;
        assert_eq!(answer.status, 403, "{host}: {}", answer.text());
    }
    Ok(())
}
