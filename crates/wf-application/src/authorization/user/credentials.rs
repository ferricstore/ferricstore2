//! How a user signs in, told apart from what it may do (ADR-064).

use crate::authorization::secret;
use crate::commands::flow::Term;

use super::User;

impl User {
    /// Whether `other` signs in as this user does: the same password, on
    /// or off, and expiry. A temporary login that is renewed stays the same.
    #[must_use]
    pub fn same_credentials(&self, other: &Self) -> bool {
        self.enabled == other.enabled
            && self.password == other.password
            && self.login == other.login
            && (self.login.is_some() || self.expires_at_ms == other.expires_at_ms)
    }

    /// A digest of what [`Self::same_credentials`] compares. Members of
    /// different releases compare theirs, so what it is made from stays as
    /// it is.
    pub(in crate::authorization) fn credentials(&self) -> Option<String> {
        let number = |at: Option<u64>| at.map_or(Term::Nil, Term::int);
        let text = |text: &[u8]| Term::Bin(text.to_vec());
        let login = self.login.as_ref().map_or(Term::Nil, |login| {
            let renewals = login.renewals.map_or(Term::Nil, |renewals| {
                Term::List(vec![
                    Term::int(renewals.ttl_ms),
                    Term::int(renewals.until_ms),
                ])
            });
            let types = login.types.iter().map(|of| text(of)).collect();
            Term::List(vec![text(&login.issuer), Term::List(types), renewals])
        });
        let ends = if self.login.is_some() {
            None
        } else {
            self.expires_at_ms
        };
        let password = self.password.as_deref();
        let mut out = Vec::new();
        Term::List(vec![
            Term::Bool(self.enabled),
            password.map_or(Term::Nil, |hash| text(hash.as_bytes())),
            login,
            number(ends),
        ])
        .encode(&mut out)?;
        Some(secret::digest(&out))
    }
}

#[cfg(test)]
mod tests;
