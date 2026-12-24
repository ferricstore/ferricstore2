//! The holdings section of a shard image (audit gap G10), after the stubs:
//! a `u64` count, then per holding Flow its partition, its id, a `u64`
//! reference count and each reference it holds to a value it does not own.

use wf_application::commands::queue::Partition;

use super::super::command::{Malformed, Reader, bin};
use super::count;
use super::cut::Cut;

/// One holding Flow: its partition, id and held references.
pub(crate) struct Holding {
    pub(crate) partition: Partition,
    pub(crate) id: Vec<u8>,
    pub(crate) refs: Vec<Vec<u8>>,
}

/// A holding to image: the Flow's partition and id, and its references.
pub(crate) type HoldingEntry<'a> = ((&'a Partition, &'a [u8]), &'a [Vec<u8>]);

/// Writes the holdings section.
pub(crate) fn encode(to: &mut impl Cut, holdings: &[HoldingEntry<'_>]) -> Option<()> {
    count(to, holdings.len())?;
    for ((partition, id), refs) in holdings {
        let out = to.out();
        bin(out, partition.name())?;
        bin(out, id)?;
        out.extend_from_slice(&u64::try_from(refs.len()).ok()?.to_be_bytes());
        for reference in *refs {
            bin(out, reference)?;
        }
        to.cut()?;
    }
    Some(())
}

/// Reads one holding.
pub(super) fn holding(reader: &mut Reader<'_>) -> Result<Holding, Malformed> {
    let partition = Partition::parse(reader.bin()?);
    let id = reader.bin()?.to_vec();
    let mut refs = Vec::new();
    for _ in 0..reader.u64()? {
        refs.push(reader.bin()?.to_vec());
    }
    Ok(Holding {
        partition,
        id,
        refs,
    })
}
