//! The store over TLS, against a server whose certificate the native port's
//! tests use.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ServerConfig, ServerConnection, StreamOwned};

use super::server::{Shared, bucket_over};
use super::*;

/// Tests run in their package's directory.
fn file(name: &str) -> String {
    format!("../wf-api-tcp/tests/session/fixtures/tls/{name}")
}

/// A server that speaks TLS as `localhost`, asked by a store that trusts the
/// authorities in `authorities`.
fn over_tls(authorities: Option<String>) -> TestResult<(S3, Shared)> {
    let chain: Result<Vec<_>, _> = CertificateDer::pem_file_iter(file("server.crt"))?.collect();
    let key = PrivateKeyDer::from_pem_file(file("server.key"))?;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(chain?, key)?;
    let config = Arc::new(config);
    ServerConnection::new(Arc::clone(&config))?;
    let (address, bucket) = bucket_over(move |stream| Tls {
        connection: ServerConnection::new(Arc::clone(&config))
            .ok()
            .map(|connection| StreamOwned::new(connection, stream)),
    })?;
    let place = format!("https://localhost:{}", address.port());
    let settings = settings(address).with_endpoint(place);
    let store = S3::open(settings, Connector { authorities }, Duration::from_secs(1))?;
    Ok((store, bucket))
}

/// A connection that is over when TLS could not begin.
struct Tls {
    connection: Option<StreamOwned<ServerConnection, TcpStream>>,
}

impl Read for Tls {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        match &mut self.connection {
            Some(connection) => connection.read(out),
            None => Ok(0),
        }
    }
}

impl Write for Tls {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        match &mut self.connection {
            Some(connection) => connection.write(bytes),
            None => Ok(0),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.connection.as_mut().map_or(Ok(()), Write::flush)
    }
}

#[test]
fn a_store_is_asked_over_tls() -> TestResult {
    let (store, bucket) = over_tls(Some(file("ca.crt")))?;
    let object: Vec<u8> = (0..300_000_u32).flat_map(u32::to_be_bytes).collect();
    store.put("a", object.clone())?;
    assert_eq!(store.read(&[whole("a")], SOON), [Ok(object)]);
    assert_eq!(held(&bucket).asked.len(), 2);
    Ok(())
}

/// Nothing is told to a server that is not who it says: not even a signature.
#[test]
fn a_server_that_is_not_trusted_is_asked_nothing() -> TestResult {
    // The machine's authorities did not sign the server's certificate.
    let (store, bucket) = over_tls(None)?;
    let why = match store.put("a", Vec::new()) {
        Err(StoreError::Failed(why)) => why,
        other => format!("{other:?}"),
    };
    assert!(why.contains("certificate"), "{why}");
    assert!(held(&bucket).asked.is_empty());
    let (store, _) = over_tls(Some(file("server.key")))?;
    let why = match store.put("a", Vec::new()) {
        Err(StoreError::Failed(why)) => why,
        other => format!("{other:?}"),
    };
    assert!(why.contains("SSL_CERT_FILE"), "{why}");
    Ok(())
}
