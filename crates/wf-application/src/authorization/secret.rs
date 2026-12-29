//! A temporary login's secret (ADR-062): 256 random bits, of which the node
//! keeps the SHA-256 digest. A slow hash protects a password someone thought
//! of; no one can try the values of this one.

use sha2::{Digest, Sha256};

use super::base64url;

/// How a kept digest starts, where a password's hash names PBKDF2.
const PREFIX: &str = "sha256$";

/// The random bytes a secret is made of.
pub const SECRET_BYTES: usize = 32;

/// The digest a login with `secret` is kept with.
///
/// ```
/// use wf_application::authorization::secret;
///
/// let kept = secret::digest(b"a random secret");
/// assert!(kept.starts_with("sha256$"));
/// assert!(secret::matches(&kept, b"a random secret"));
/// assert!(!secret::matches(&kept, b"another"));
/// ```
#[must_use]
pub fn digest(secret: &[u8]) -> String {
    format!("{PREFIX}{}", base64url::encode(&Sha256::digest(secret)))
}

/// Whether a kept hash is a login's digest.
pub(super) fn is_digest(hash: &str) -> bool {
    hash.strip_prefix(PREFIX)
        .and_then(base64url::decode)
        .is_some_and(|digest| digest.len() == SECRET_BYTES)
}

/// Whether `secret` is the one `kept` is the digest of. It takes as long
/// whether they differ early or late.
#[must_use]
pub fn matches(kept: &str, secret: &[u8]) -> bool {
    let Some(kept) = kept.strip_prefix(PREFIX).and_then(base64url::decode) else {
        return false;
    };
    let given = Sha256::digest(secret);
    kept.len() == given.len()
        && kept
            .iter()
            .zip(given.iter())
            .fold(0_u8, |differ, (one, other)| differ | (one ^ other))
            == 0
}
