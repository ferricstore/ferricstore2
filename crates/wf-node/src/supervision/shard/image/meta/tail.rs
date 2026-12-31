//! What a Flow's fields end with: a byte that says what follows, then a stored
//! value as the payload (audit gap G16), how often the Flow was released
//! (ADR-048) and the pack it was restored from (ADR-068). One that has none of
//! what was added is written as before it, so that an earlier release reads it.

use wf_application::commands::flow::record::{FlowMeta, FromPack};

use super::super::super::command::{Malformed, Reader, bin};

/// The payload is a value by reference: the reference.
const REFERENCED: u8 = 1;
/// The Flow was released: how often, a `u64`.
const RELEASED: u8 = 1 << 1;
/// It was restored: the pack's name, and the Flow's version there, a `u64`.
const RESTORED: u8 = 1 << 2;

pub(super) fn encode(out: &mut Vec<u8>, meta: &FlowMeta) -> Option<()> {
    let has = |is: bool, bit: u8| if is { bit } else { 0 };
    out.push(
        has(meta.payload_ref.is_some(), REFERENCED)
            | has(meta.releases > 0, RELEASED)
            | has(meta.from_pack.is_some(), RESTORED),
    );
    if let Some(reference) = &meta.payload_ref {
        bin(out, reference)?;
    }
    if meta.releases > 0 {
        out.extend_from_slice(&meta.releases.to_be_bytes());
    }
    if let Some(from) = &meta.from_pack {
        bin(out, &from.pack)?;
        out.extend_from_slice(&from.version.to_be_bytes());
    }
    Some(())
}

/// The bits of a tail, none but those above.
fn bits(reader: &mut Reader<'_>) -> Result<u8, Malformed> {
    let bits = reader.u8()?;
    let known = REFERENCED | RELEASED | RESTORED;
    (bits & !known == 0).then_some(bits).ok_or(Malformed)
}

/// Gives `meta` what [`encode`] wrote.
pub(super) fn decode(reader: &mut Reader<'_>, meta: &mut FlowMeta) -> Result<(), Malformed> {
    let bits = bits(reader)?;
    if bits & REFERENCED != 0 {
        meta.payload_ref = Some(reader.bin()?.to_vec());
    }
    if bits & RELEASED != 0 {
        meta.releases = reader.u64()?;
    }
    if bits & RESTORED != 0 {
        meta.from_pack = Some(Box::new(FromPack {
            pack: reader.bin()?.to_vec(),
            version: reader.u64()?,
        }));
    }
    Ok(())
}

/// Reads a tail as [`decode`] does, and keeps nothing of it.
pub(in super::super) fn validate(reader: &mut Reader<'_>) -> Result<(), Malformed> {
    let bits = bits(reader)?;
    if bits & REFERENCED != 0 {
        reader.bin()?;
    }
    if bits & RELEASED != 0 {
        reader.take(8)?;
    }
    if bits & RESTORED != 0 {
        reader.bin()?;
        reader.take(8)?;
    }
    Ok(())
}
