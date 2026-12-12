//! TLS on the native port (ADR-028), as Elixir's `TlsListener`: the node's
//! certificate chain and key, TLS 1.3 and 1.2 through rustls with the ring
//! provider, and, with a CA, only clients holding a certificate it signed
//! (Elixir's `verify_peer` with `fail_if_no_peer_cert`).

use std::fmt;
use std::path::Path;
use std::sync::Arc;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig};
use tokio_rustls::TlsAcceptor;

/// The node's TLS configuration.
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

/// The certificates in the PEM file at `path`; at least one.
fn certificates(path: &Path) -> Result<Vec<CertificateDer<'static>>, String> {
    let chain = CertificateDer::pem_file_iter(path)
        .map_err(|error| at(path, error))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| at(path, error))?;
    if chain.is_empty() {
        return Err(at(path, "holds no certificate"));
    }
    Ok(chain)
}

impl Tls {
    /// The configuration of the certificate chain in `cert`, its key in
    /// `key` and, with `ca`, the CA whose certificates clients must hold;
    /// each a PEM file.
    ///
    /// # Errors
    /// A file that cannot be read or holds no usable certificate or key.
    pub fn from_files(cert: &Path, key: &Path, ca: Option<&Path>) -> Result<Self, String> {
        let chain = certificates(cert)?;
        let key = PrivateKeyDer::from_pem_file(key).map_err(|error| at(key, error))?;
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
            .map_err(|error| error.to_string())?;
        let builder = match ca {
            None => builder.with_no_client_auth(),
            Some(ca) => {
                let mut roots = RootCertStore::empty();
                for certificate in certificates(ca)? {
                    roots.add(certificate).map_err(|error| at(ca, error))?;
                }
                let verifier =
                    WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                        .build()
                        .map_err(|error| at(ca, error))?;
                builder.with_client_cert_verifier(verifier)
            }
        };
        let mut config = builder
            .with_single_cert(chain, key)
            .map_err(|error| at(cert, error))?;
        config.ticketer =
            rustls::crypto::ring::Ticketer::new().map_err(|error| error.to_string())?;
        Ok(Self {
            acceptor: TlsAcceptor::from(Arc::new(config)),
        })
    }

    pub(super) const fn acceptor(&self) -> &TlsAcceptor {
        &self.acceptor
    }
}
