//! HTTPS (ADR-038), as the native port's TLS (ADR-028): the node's
//! certificate chain and key, TLS 1.3 and 1.2 through rustls with the ring
//! provider. It offers `http/1.1`, so a client that speaks only HTTP/2 is
//! refused in the handshake rather than served a protocol it did not ask
//! for.

use std::fmt;
use std::path::Path;
use std::sync::Arc;

use rustls::ServerConfig;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::TlsAcceptor;

/// The listener's TLS configuration.
pub struct Tls {
    acceptor: TlsAcceptor,
}

impl fmt::Debug for Tls {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Tls")
    }
}

/// `error` named by the file it came from.
fn at(path: &Path, error: impl fmt::Display) -> String {
    format!("{}: {error}", path.display())
}

impl Tls {
    /// The configuration of the certificate chain in `cert` and its key in
    /// `key`, each a PEM file.
    ///
    /// # Errors
    /// A file that cannot be read or holds no usable certificate or key.
    pub fn from_files(cert: &Path, key: &Path) -> Result<Self, String> {
        let chain = CertificateDer::pem_file_iter(cert)
            .map_err(|error| at(cert, error))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| at(cert, error))?;
        if chain.is_empty() {
            return Err(at(cert, "holds no certificate"));
        }
        let key = PrivateKeyDer::from_pem_file(key).map_err(|error| at(key, error))?;
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut config = ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
            .map_err(|error| error.to_string())?
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .map_err(|error| at(cert, error))?;
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        config.ticketer =
            rustls::crypto::ring::Ticketer::new().map_err(|error| error.to_string())?;
        Ok(Self {
            acceptor: TlsAcceptor::from(Arc::new(config)),
        })
    }

    /// What takes a connection's handshake.
    pub(super) const fn acceptor(&self) -> &TlsAcceptor {
        &self.acceptor
    }
}
