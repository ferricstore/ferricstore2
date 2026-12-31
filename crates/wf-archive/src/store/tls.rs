//! Whom the archive trusts: the machine's certificate authorities.

use std::sync::Arc;

use rustls::crypto::ring::default_provider;
use rustls::{ClientConfig, RootCertStore};
use rustls_pki_types::CertificateDer;
use rustls_pki_types::pem::PemObject;

/// Where systems keep them: Debian and Alpine, Red Hat, macOS.
const FILES: [&str; 3] = [
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/etc/ssl/cert.pem",
];

/// The authorities in the PEM file at `path`; none when it cannot be read.
fn read(path: &str) -> RootCertStore {
    let mut roots = RootCertStore::empty();
    if let Ok(certificates) = CertificateDer::pem_file_iter(path) {
        roots.add_parsable_certificates(certificates.filter_map(Result::ok));
    }
    roots
}

/// The settings of a TLS connection that trusts the authorities in the file
/// `SSL_CERT_FILE` names, or in the first of [`FILES`] that has any.
pub(super) fn config(named: Option<&str>) -> Result<Arc<ClientConfig>, String> {
    let files = named.map_or(&FILES[..], |_| &[]);
    let roots = named
        .into_iter()
        .chain(files.iter().copied())
        .map(read)
        .find(|roots| !roots.is_empty())
        .ok_or("no certificate authorities found: name their file in SSL_CERT_FILE")?;
    ClientConfig::builder_with_provider(Arc::new(default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|error| error.to_string())
        .map(|config| Arc::new(config.with_root_certificates(roots).with_no_client_auth()))
}
