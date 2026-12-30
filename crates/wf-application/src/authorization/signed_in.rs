//! Who gave a command, and as whom it signed in (ADR-064).

use super::user::User;

/// The name a caller signed in with, and a digest of the credentials the
/// user had then. The member that decides the caller's command compares it
/// with the user as it is by now: where the command was given may not know
/// yet that the user has another password, or is gone.
///
/// ```
/// use wf_application::authorization::{Rule, SignedIn, User};
///
/// let mut scaler = User::new();
/// scaler.apply(&[Rule::On, Rule::Hash("hash".to_owned())])?;
/// let caller = SignedIn::of(b"scaler", &scaler);
/// assert_eq!(caller.name(), b"scaler");
///
/// // What it may do changed: it is still signed in.
/// scaler.apply(&[Rule::AllCommands])?;
/// assert!(caller.holds(&scaler));
///
/// // It has another password: whoever signed in before is not any more.
/// scaler.apply(&[Rule::Hash("another".to_owned())])?;
/// assert!(!caller.holds(&scaler));
/// # Ok::<(), String>(())
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SignedIn {
    name: Vec<u8>,
    /// None for a session that ended: it holds for no user.
    credentials: Option<String>,
}

impl SignedIn {
    /// Whoever signed in as `name` while it was `user`.
    #[must_use]
    pub fn of(name: &[u8], user: &User) -> Self {
        Self {
            name: name.to_vec(),
            credentials: user.credentials(),
        }
    }

    /// Whoever had the session of `name` that ended.
    pub(super) fn ended(name: &[u8]) -> Self {
        Self {
            name: name.to_vec(),
            credentials: None,
        }
    }

    /// The same caller as another member told of it, by
    /// [`Self::name`] and [`Self::credentials`].
    #[must_use]
    pub fn told(name: Vec<u8>, credentials: Vec<u8>) -> Self {
        Self {
            name,
            credentials: String::from_utf8(credentials)
                .ok()
                .filter(|digest| !digest.is_empty()),
        }
    }

    /// The user's name.
    #[must_use]
    pub fn name(&self) -> &[u8] {
        &self.name
    }

    /// The digest of the credentials it signed in with; empty for a session
    /// that ended.
    #[must_use]
    pub fn credentials(&self) -> &[u8] {
        self.credentials.as_deref().unwrap_or_default().as_bytes()
    }

    /// Whether `user`, who has the name now, still signs in as then.
    #[must_use]
    pub fn holds(&self, user: &User) -> bool {
        self.credentials.is_some() && self.credentials == user.credentials()
    }
}
