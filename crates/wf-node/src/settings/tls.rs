//! The TLS listener's settings (ADR-028), under Elixir's names.

use std::collections::BTreeMap;
use std::path::PathBuf;

use super::{positive, switch};

/// The TLS listener's settings (ADR-028).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TlsSettings {
    /// The port the TLS listener binds.
    pub port: u16,
    /// The PEM certificate chain.
    pub cert: PathBuf,
    /// The PEM private key.
    pub key: PathBuf,
    /// The PEM CA whose certificates clients must hold; none asks none.
    pub ca: Option<PathBuf>,
    /// The TLS port clients are told, when not the one bound.
    pub advertise_port: Option<u16>,
    /// Whether the plain port refuses every connection.
    pub required: bool,
}

/// The TLS listener the settings ask for, under Elixir's names; `None`
/// for none.
///
/// # Errors
/// TLS asked for in part (a port without a certificate and key, files
/// without a port, TLS required without a TLS port), or a malformed
/// value: a node does not fall back to plaintext unasked.
pub fn tls(settings: &BTreeMap<String, String>) -> Result<Option<TlsSettings>, String> {
    const PORT: &str = "FERRICSTORE_NATIVE_TLS_PORT";
    const CERT: &str = "FERRICSTORE_NATIVE_TLS_CERT_FILE";
    const KEY: &str = "FERRICSTORE_NATIVE_TLS_KEY_FILE";
    const CA: &str = "FERRICSTORE_NATIVE_TLS_CA_CERT_FILE";
    const ADVERTISE: &str = "FERRICSTORE_NATIVE_ADVERTISE_TLS_PORT";
    const REQUIRE: &str = "FERRICSTORE_REQUIRE_TLS";
    let text = |name: &str| {
        settings
            .get(name)
            .filter(|value| !value.trim().is_empty())
            .cloned()
    };
    let required = switch(settings, REQUIRE, false)?;
    let Some(port) = positive::<u16>(settings, PORT)? else {
        if let Some(name) = [CERT, KEY, CA, ADVERTISE]
            .into_iter()
            .find(|name| text(name).is_some())
        {
            return Err(format!("{name} needs {PORT}"));
        }
        if required {
            return Err(format!("{REQUIRE} needs {PORT}"));
        }
        return Ok(None);
    };
    let (Some(cert), Some(key)) = (text(CERT), text(KEY)) else {
        return Err(format!("{PORT} needs {CERT} and {KEY}"));
    };
    Ok(Some(TlsSettings {
        port,
        cert: PathBuf::from(cert),
        key: PathBuf::from(key),
        ca: text(CA).map(PathBuf::from),
        advertise_port: positive(settings, ADVERTISE)?,
        required,
    }))
}
