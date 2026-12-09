//! The keys section of a snapshot image (ADR-036), last in a node's own
//! image and in a replicated export's trailer: a `u64` count, then per key
//! its name, a term flag, its value and its optional expiry time. An image
//! written before keys existed ends without the section and restores none.

use wf_application::commands::kv::{Entry, Value};

use super::super::command::{Malformed, Reader, bin, optional_u64};

/// A key and its entry, as an image restores them.
pub(crate) type KeyImage = (Vec<u8>, Entry);

/// Writes the section: every key still live at `now`.
pub(crate) fn encode<'a>(
    out: &mut Vec<u8>,
    now: u64,
    keys: impl Iterator<Item = (&'a Vec<u8>, &'a Entry)>,
) -> Option<()> {
    let at = out.len();
    out.extend_from_slice(&0_u64.to_be_bytes());
    let mut count: u64 = 0;
    for (key, entry) in keys.filter(|(_, entry)| entry.live(now)) {
        bin(out, key)?;
        out.push(u8::from(entry.value.term));
        bin(out, &entry.value.bytes)?;
        optional_u64(out, entry.expires_at);
        count = count.checked_add(1)?;
    }
    out.get_mut(at..at.checked_add(8)?)?
        .copy_from_slice(&count.to_be_bytes());
    Some(())
}

/// Reads the section when the image has one, else no keys.
pub(super) fn decode(reader: &mut Reader<'_>) -> Result<Vec<KeyImage>, Malformed> {
    if reader.0.is_empty() {
        return Ok(Vec::new());
    }
    let count = reader.u64()?;
    let mut keys = Vec::new();
    for _ in 0..count {
        let key = reader.bin()?.to_vec();
        let term = match reader.u8()? {
            0 => false,
            1 => true,
            _ => return Err(Malformed),
        };
        let bytes = reader.bin()?.to_vec();
        let expires_at = reader.optional_u64()?;
        if key.is_empty() {
            return Err(Malformed);
        }
        keys.push((
            key,
            Entry {
                value: Value { bytes, term },
                expires_at,
            },
        ));
    }
    Ok(keys)
}
