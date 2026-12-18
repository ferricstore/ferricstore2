//! HTTPS: the same API through TLS 1.3 and 1.2, with the test-only
//! certificates of the native port's TLS tests.

use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use wf_api_http::server::{Settings, Tls};

use super::client::Client;
use super::hosts::page;
use super::node::Scripted;
use super::{Running, TestResult};

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../wf-api-tcp/tests/session/fixtures/tls")
        .join(name)
}

fn secured() -> TestResult<Running> {
    let tls = Tls::from_files(&fixture("server.crt"), &fixture("server.key"))?;
    Running::start_with(Scripted::open(), Settings::default(), Some(Arc::new(tls)))
}

/// A client that trusts the test CA and offers `protocols`.
fn config(protocols: &[&[u8]]) -> TestResult<Arc<ClientConfig>> {
    let mut roots = RootCertStore::empty();
    for certificate in CertificateDer::pem_file_iter(fixture("ca.crt"))? {
        roots.add(certificate?)?;
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = protocols.iter().map(|name| name.to_vec()).collect();
    Ok(Arc::new(config))
}

type Secure = StreamOwned<ClientConnection, TcpStream>;

fn connect(running: &Running, config: Arc<ClientConfig>) -> TestResult<Client<Secure>> {
    let socket = TcpStream::connect(running.address)?;
    socket.set_read_timeout(Some(Duration::from_secs(5)))?;
    let connection = ClientConnection::new(config, ServerName::try_from("localhost")?)?;
    Ok(Client::over(StreamOwned::new(connection, socket)))
}

#[test]
fn https_serves_the_same_api() -> TestResult {
    let running = secured()?;
    let mut client = connect(&running, config(&[b"http/1.1"])?)?;
    let answer = client.post(r#"{"commands":[["PING"],["FLOW.GET","f1"]]}"#)?;
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(answer.json()?["results"][1]["value"]["id"], "f1");
    assert_eq!(client.request("GET", "/health", &[], b"")?.status, 200);
    // A client that names no protocol is served HTTP/1.1 as well.
    let mut client = connect(&running, config(&[])?)?;
    assert_eq!(client.post(r#"{"commands":[["PING"]]}"#)?.status, 200);
    Ok(())
}

/// Nobody else holds the certificate of the name a page was opened under,
/// so no other site's page reaches the listener under it.
#[test]
fn a_page_reaches_a_tls_listener_under_any_name() -> TestResult {
    let running = secured()?;
    let mut client = connect(&running, config(&[b"http/1.1"])?)?;
    let answer = page(&mut client, "https", "db.example.com")?;
    assert_eq!(answer.status, 200, "{}", answer.text());
    Ok(())
}

#[test]
fn a_client_that_speaks_only_http2_is_refused_in_the_handshake() -> TestResult {
    let running = secured()?;
    let mut client = connect(&running, config(&[b"h2"])?)?;
    assert!(client.post(r#"{"commands":[["PING"]]}"#).is_err());
    Ok(())
}

#[test]
fn a_plain_request_to_the_tls_listener_gets_no_answer() -> TestResult {
    let running = secured()?;
    let mut client = running.client()?;
    client.begin_post(r#"{"commands":[["PING"]]}"#)?;
    assert!(client.answer().is_err(), "no HTTP answer in the clear");
    Ok(())
}

#[test]
fn files_that_hold_no_certificate_or_key_are_named() -> TestResult {
    let missing = fixture("absent.crt");
    let Err(error) = Tls::from_files(&missing, &fixture("server.key")) else {
        return Err("a missing certificate was taken".into());
    };
    assert!(error.contains("absent.crt"), "{error}");
    // A certificate where the key should be.
    let Err(error) = Tls::from_files(&fixture("server.crt"), &fixture("server.crt")) else {
        return Err("a certificate was taken as a key".into());
    };
    assert!(error.contains("server.crt"), "{error}");
    Ok(())
}
