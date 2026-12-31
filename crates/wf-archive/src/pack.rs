//! A pack: finished Flows in one object, and where each is in another
//! (ADR-068, decision 6).
//!
//! ```
//! use wf_archive::pack::{About, Filter, Flow, Index, Packer, flow_at};
//!
//! let about = About {
//!     flow_type: b"mail",
//!     state: b"completed",
//!     created_at_ms: 1_000,
//!     finished_at_ms: 2_000,
//!     version: 3,
//! };
//! let mut packer = Packer::new();
//! packer.add(&Flow { partition: b"acme", id: b"mail-1", about, body: b"its image" })?;
//! let packed = packer.finish()?;
//!
//! // A read takes the filter, which says no for most packs, then the index,
//! // then the one block the Flow is in.
//! assert!(Filter::read(&packed.index)?.may_have(b"acme", b"mail-1"));
//! let index = Index::read(&packed.index)?;
//! let entry = index.find(b"acme", b"mail-1").ok_or("not there")?;
//! let place = index.place(entry).ok_or("no such block")?;
//! let block = packed.data.get(place.range()).ok_or("no such bytes")?;
//! assert_eq!(flow_at(block, entry)?.body, b"its image");
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! The object of the Flows, `.fpk`, is [`DATA_MAGIC`] and blocks: the length of
//! what a block holds, the length of what is stored, the CRC-32 of the first
//! length and of what is stored, a `u32` each, and the Flows compressed with zstd. The object of the index, `.fpi`, is
//! [`INDEX_MAGIC`], the filter in the same frame, uncompressed, and the
//! entries in the same frame, compressed. Numbers are big-endian.

mod bytes;
mod filter;
mod index;
mod rest;
mod write;

use std::fmt;

pub use filter::Filter;
pub use index::{Entry, Index, Place};
pub use rest::{Rest, index_without, without};
pub use write::{Packed, Packer, Summary};

use bytes::Reader;

/// What the object of a pack's Flows begins with; the last byte is the form's
/// version.
pub const DATA_MAGIC: [u8; 8] = *b"FS2PACK\x01";
/// What the object of a pack's index begins with.
pub const INDEX_MAGIC: [u8; 8] = *b"FS2PIDX\x01";

/// How much a block holds before it is closed: a Flow is never in two.
pub const BLOCK_BYTES: usize = 64 * 1024;

/// The longest a block or an index can be once it is read: the longest Flow, a
/// block that was almost full before it, and its names.
const LONGEST: usize = (1 << 30) + (1 << 20);

/// zstd's level: more saves a few percent for five times the CPU (ADR-068).
const ZSTD_LEVEL: i32 = 3;

/// The lengths and the checksum before a frame's bytes.
const FRAME_BYTES: usize = 12;

/// What can be wrong with a pack.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PackError {
    /// It is not of a form this release reads.
    Form,
    /// Its bytes are not what was written.
    Damaged,
    /// More than a pack has room for.
    Full,
}

impl fmt::Display for PackError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Form => "the pack is of a form that this release does not read",
            Self::Damaged => "the pack is damaged",
            Self::Full => "the pack has no room for more",
        })
    }
}

impl std::error::Error for PackError {}

/// What an index says of a Flow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct About<'a> {
    /// Its type.
    pub flow_type: &'a [u8],
    /// The state it finished in.
    pub state: &'a [u8],
    /// When it was created.
    pub created_at_ms: u64,
    /// When it changed last.
    pub finished_at_ms: u64,
    /// How often it changed.
    pub version: u64,
}

/// A Flow of a pack.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Flow<'a> {
    /// Its partition, as the node writes one.
    pub partition: &'a [u8],
    /// Its id.
    pub id: &'a [u8],
    /// What the index says of it.
    pub about: About<'a>,
    /// Everything else, as the node writes it.
    pub body: &'a [u8],
}

/// A Flow read from a pack.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Taken {
    /// Its partition, as the node writes one.
    pub partition: Vec<u8>,
    /// Its id.
    pub id: Vec<u8>,
    /// Its type.
    pub flow_type: Vec<u8>,
    /// The state it finished in.
    pub state: Vec<u8>,
    /// When it was created.
    pub created_at_ms: u64,
    /// When it changed last.
    pub finished_at_ms: u64,
    /// How often it changed.
    pub version: u64,
    /// Everything else, as the node writes it.
    pub body: Vec<u8>,
}

impl Taken {
    /// The same, borrowed: a pack that is written again takes it so.
    #[must_use]
    pub fn flow(&self) -> Flow<'_> {
        Flow {
            partition: &self.partition,
            id: &self.id,
            about: About {
                flow_type: &self.flow_type,
                state: &self.state,
                created_at_ms: self.created_at_ms,
                finished_at_ms: self.finished_at_ms,
                version: self.version,
            },
            body: &self.body,
        }
    }

    fn read(reader: &mut Reader<'_>) -> Option<Self> {
        Some(Self {
            partition: reader.bytes()?.to_vec(),
            id: reader.bytes()?.to_vec(),
            flow_type: reader.bytes()?.to_vec(),
            state: reader.bytes()?.to_vec(),
            created_at_ms: reader.long()?,
            finished_at_ms: reader.long()?,
            version: reader.long()?,
            body: reader.bytes()?.to_vec(),
        })
    }
}

/// Writes `flow` as a block holds it.
fn write_flow(out: &mut Vec<u8>, flow: &Flow<'_>) -> Result<(), PackError> {
    let about = &flow.about;
    for part in [flow.partition, flow.id, about.flow_type, about.state] {
        bytes::put(out, part)?;
    }
    for number in [about.created_at_ms, about.finished_at_ms, about.version] {
        out.extend_from_slice(&number.to_be_bytes());
    }
    bytes::put(out, flow.body)
}

/// The Flow of `entry` in `block`, the bytes at the entry's place.
///
/// # Errors
/// Bytes that are not what was written.
pub fn flow_at(block: &[u8], entry: &Entry) -> Result<Taken, PackError> {
    let raw = bytes::unframed(block)?.1;
    let raw = zstd_read(raw.stored, raw.length)?;
    let (from, length) = (bytes::size(entry.offset)?, bytes::size(entry.length)?);
    let flow = raw
        .get(from..)
        .and_then(|rest| rest.get(..length))
        .ok_or(PackError::Damaged)?;
    let taken = Taken::read(&mut Reader(flow)).ok_or(PackError::Damaged)?;
    let same = taken.partition == entry.partition
        && taken.id == entry.id
        && (taken.finished_at_ms, taken.version) == (entry.finished_at_ms, entry.version);
    same.then_some(taken).ok_or(PackError::Damaged)
}

/// Every Flow of the object of a pack's Flows, in the order it was written. It
/// needs no index, so one that was lost can be made again.
///
/// # Errors
/// Bytes that are not what was written.
pub fn flows(data: &[u8], mut each: impl FnMut(Taken)) -> Result<(), PackError> {
    let mut rest = data.strip_prefix(&DATA_MAGIC).ok_or(PackError::Form)?;
    while !rest.is_empty() {
        let (after, block) = bytes::unframed(rest)?;
        let raw = zstd_read(block.stored, block.length)?;
        let mut reader = Reader(&raw);
        while !reader.0.is_empty() {
            each(Taken::read(&mut reader).ok_or(PackError::Damaged)?);
        }
        rest = after;
    }
    Ok(())
}

fn zstd_read(stored: &[u8], length: usize) -> Result<Vec<u8>, PackError> {
    if length > LONGEST {
        return Err(PackError::Damaged);
    }
    let raw = zstd::bulk::decompress(stored, length).map_err(|_| PackError::Damaged)?;
    (raw.len() == length)
        .then_some(raw)
        .ok_or(PackError::Damaged)
}
