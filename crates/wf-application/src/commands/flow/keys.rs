//! Value reference names and digests as the Elixir server writes them.
//!
//! A reference is `f:{<tag>}:v:<kind>:...` where the tag of an auto bucket is
//! `fa:<bucket>` and that of a named partition is `f:` and the URL-safe
//! base64 of the first 16 bytes of the SHA-256 of its name (data format 2).
//! Clients treat references as opaque and hand them back to read values.

use sha2::{Digest, Sha256};

use crate::routing::{Partition, write_base64url_nopad};

/// Appends `value` in decimal digits.
pub(super) fn push_u64(out: &mut Vec<u8>, mut value: u64) {
    let mut buf = [0_u8; 20];
    let mut pos = buf.len();
    loop {
        let digit = u8::try_from(value.checked_rem(10).unwrap_or(0)).unwrap_or(0);
        pos = pos.saturating_sub(1);
        if let Some(slot) = buf.get_mut(pos) {
            *slot = b'0'.wrapping_add(digit);
        }
        value = value.checked_div(10).unwrap_or(0);
        if value == 0 {
            break;
        }
    }
    if let Some(slice) = buf.get(pos..) {
        out.extend_from_slice(slice);
    }
}

/// Appends [`value_ref`] directly into `out` without allocating.
pub fn write_value_ref(
    out: &mut Vec<u8>,
    partition: &Partition,
    kind: char,
    id: &[u8],
    version: u64,
) {
    out.extend_from_slice(b"f:{");
    partition.write_tag(out);
    out.extend_from_slice(b"}:v:");
    let mut kind_buf = [0_u8; 4];
    out.extend_from_slice(kind.encode_utf8(&mut kind_buf).as_bytes());
    out.push(b':');
    out.extend_from_slice(id);
    out.push(b':');
    push_u64(out, version);
}

/// The reference of a Flow's payload, result or error: `kind` is `p`, `r`
/// or `e`.
#[must_use]
pub fn value_ref(partition: &Partition, kind: char, id: &[u8], version: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(id.len().saturating_add(56));
    write_value_ref(&mut out, partition, kind, id, version);
    out
}

/// Appends [`named_value_ref`] directly into `out` without allocating.
pub fn write_named_value_ref(
    out: &mut Vec<u8>,
    partition: &Partition,
    owner: &[u8],
    name: &[u8],
    version: u64,
) {
    write_named_value_prefix(out, partition, owner);
    write_named_value_end(out, name, version);
}

/// What every reference of the values of `partition` begins with, up to the
/// letter of its kind.
pub(super) fn value_prefix(partition: &Partition) -> Vec<u8> {
    let mut out = b"f:{".to_vec();
    partition.write_tag(&mut out);
    out.extend_from_slice(b"}:v:");
    out
}

/// [`write_named_value_prefix`] on its own.
pub(super) fn named_value_prefix(partition: &Partition, owner: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(owner.len().saturating_mul(2).saturating_add(36));
    write_named_value_prefix(&mut out, partition, owner);
    out
}

/// [`write_named_value_end`] on its own.
pub(super) fn named_value_end(name: &[u8], version: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(name.len().saturating_mul(2).saturating_add(21));
    write_named_value_end(&mut out, name, version);
    out
}

/// What the references of all named values of Flow `owner` begin with.
pub(super) fn write_named_value_prefix(out: &mut Vec<u8>, partition: &Partition, owner: &[u8]) {
    out.extend_from_slice(b"f:{");
    partition.write_tag(out);
    out.extend_from_slice(b"}:v:n:");
    write_base64url_nopad(owner, out);
    out.push(b':');
}

/// What the reference of one named value ends with.
pub(super) fn write_named_value_end(out: &mut Vec<u8>, name: &[u8], version: u64) {
    write_base64url_nopad(name, out);
    out.push(b':');
    push_u64(out, version);
}

/// The reference of a named value owned by Flow `owner`.
#[must_use]
pub fn named_value_ref(partition: &Partition, owner: &[u8], name: &[u8], version: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(
        owner
            .len()
            .saturating_add(name.len())
            .saturating_mul(2)
            .saturating_add(56),
    );
    write_named_value_ref(&mut out, partition, owner, name, version);
    out
}

/// The prefix of the keys Elixir writes a Flow's governance records under:
/// `f:{<tag>}:gov:<kind>:` (`e` effects, `li` the ledger index).
#[must_use]
pub fn governance_prefix(partition: &Partition, kind: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(kind.len().saturating_add(36));
    out.extend_from_slice(b"f:{");
    partition.write_tag(&mut out);
    out.extend_from_slice(b"}:gov:");
    out.extend_from_slice(kind.as_bytes());
    out.push(b':');
    out
}

/// Returns the 64-byte lowercase hex SHA-256 of `bytes` on the stack.
#[must_use]
pub fn digest_hex(bytes: &[u8]) -> [u8; 64] {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut hex = [0_u8; 64];
    for (pair, byte) in hex
        .as_chunks_mut::<2>()
        .0
        .iter_mut()
        .zip(Sha256::digest(bytes))
    {
        *pair = [
            HEX.get(usize::from(byte >> 4)).copied().unwrap_or(b'0'),
            HEX.get(usize::from(byte & 0x0F)).copied().unwrap_or(b'0'),
        ];
    }
    hex
}

/// Appends the 64-byte lowercase hex SHA-256 of `bytes` directly into `out`.
pub fn write_digest(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&digest_hex(bytes));
}

/// The lowercase hex SHA-256 of a stored value.
#[must_use]
pub fn digest(bytes: &[u8]) -> Vec<u8> {
    digest_hex(bytes).to_vec()
}
