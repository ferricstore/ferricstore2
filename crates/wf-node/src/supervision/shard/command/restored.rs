//! The record of a finished Flow that comes back from a pack of the archive
//! (ADR-068, decision 15). It has the image as the pack has it, so every member
//! puts back the same: the partition, when the Flow goes again (`u64`), the
//! pack's name, the image, a `u32` count of values that were gone, each its
//! reference and its bytes, and a `u32` count of the references that the Flow
//! holds.

use wf_application::commands::queue::Partition;

use super::{Malformed, Out, Reader, bin};

/// A Flow of a pack, back on the node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Restored {
    pub(crate) partition: Partition,
    /// When its retention ends now.
    pub(crate) until: u64,
    /// The name of its pack.
    pub(crate) pack: Vec<u8>,
    /// The Flow and its history, as its cold file had them.
    pub(crate) image: Vec<u8>,
    /// The values it refers to that were gone: their references and bytes.
    pub(crate) values: Vec<(Vec<u8>, Vec<u8>)>,
    /// The values of others that stay as long as it does.
    pub(crate) held: Vec<Vec<u8>>,
}

/// Writes how many of something follow.
fn count(out: &mut impl Out, items: usize) -> Option<()> {
    out.put(&u32::try_from(items).ok()?.to_be_bytes());
    Some(())
}

pub(super) fn encode(restored: &Restored, out: &mut impl Out) -> Option<()> {
    bin(out, restored.partition.name())?;
    out.put(&restored.until.to_be_bytes());
    bin(out, &restored.pack)?;
    bin(out, &restored.image)?;
    count(out, restored.values.len())?;
    for (reference, bytes) in &restored.values {
        bin(out, reference)?;
        bin(out, bytes)?;
    }
    count(out, restored.held.len())?;
    restored
        .held
        .iter()
        .try_for_each(|reference| bin(out, reference))
}

pub(super) fn decode(reader: &mut Reader<'_>) -> Result<Restored, Malformed> {
    let partition = Partition::parse(reader.bin()?);
    let until = reader.u64()?;
    let pack = reader.bin()?.to_vec();
    let image = reader.bin()?.to_vec();
    let mut values = Vec::new();
    for _ in 0..u32::from_be_bytes(reader.array()?) {
        values.push((reader.bin()?.to_vec(), reader.bin()?.to_vec()));
    }
    let mut held = Vec::new();
    for _ in 0..u32::from_be_bytes(reader.array()?) {
        held.push(reader.bin()?.to_vec());
    }
    Ok(Restored {
        partition,
        until,
        pack,
        image,
        values,
        held,
    })
}
