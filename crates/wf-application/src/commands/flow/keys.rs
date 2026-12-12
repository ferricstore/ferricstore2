//! Value reference names and digests as the Elixir server writes them.
//!
//! A reference is `f:{<tag>}:v:<kind>:...` where the tag of an auto bucket is
//! `fa:<bucket>` and that of a named partition is `f:` and the URL-safe
//! base64 of the first 16 bytes of the SHA-256 of its name (data format 2).
//! Clients treat references as opaque and hand them back to read values.

use sha2::{Digest, Sha256};

use crate::routing::{Partition, base64url_nopad};

fn push_u64(out: &mut Vec<u8>, mut value: u64) {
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

/// The reference of a named value owned by Flow `owner`.
#[must_use]
pub fn named_value_ref(partition: &Partition, owner: &[u8], name: &[u8], version: u64) -> Vec<u8> {
    let owner_b64 = base64url_nopad(owner);
    let name_b64 = base64url_nopad(name);
    let mut out = Vec::with_capacity(
        owner_b64
            .len()
            .saturating_add(name_b64.len())
            .saturating_add(56),
    );
    out.extend_from_slice(b"f:{");
    partition.write_tag(&mut out);
    out.extend_from_slice(b"}:v:n:");
    out.extend_from_slice(owner_b64.as_bytes());
    out.push(b':');
    out.extend_from_slice(name_b64.as_bytes());
    out.push(b':');
    push_u64(&mut out, version);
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

/// The lowercase hex SHA-256 of a stored value.
#[must_use]
pub fn digest(bytes: &[u8]) -> Vec<u8> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = Vec::with_capacity(64);
    for byte in Sha256::digest(bytes) {
        for nibble in [byte >> 4, byte & 0x0F] {
            out.push(HEX.get(usize::from(nibble)).copied().unwrap_or(b'0'));
        }
    }
    out
}
