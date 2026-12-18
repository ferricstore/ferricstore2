//! `Authorization: Basic` (RFC 7617), as `ferricstore-http` reads it: the
//! scheme in any case, then the padded base64 of `user:password`. The user
//! is not empty; the password may hold colons and may be empty.

#[cfg(test)]
mod tests;

use crate::codec::base64;

/// A user and a password.
pub(crate) type Credentials = (Vec<u8>, Vec<u8>);

/// The credentials `header` carries.
pub(crate) fn credentials(header: &[u8]) -> Option<Credentials> {
    let space = header.iter().position(|byte| *byte == b' ')?;
    let (scheme, token) = header.split_at_checked(space)?;
    if !scheme.eq_ignore_ascii_case(b"basic") {
        return None;
    }
    let decoded = base64::decode(token.trim_ascii())?;
    let colon = decoded.iter().position(|byte| *byte == b':')?;
    let (user, rest) = decoded.split_at_checked(colon)?;
    let password = rest.get(1..)?;
    (!user.is_empty()).then(|| (user.to_vec(), password.to_vec()))
}
