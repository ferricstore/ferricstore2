//! A follower's newest snapshot as stored (ADR-023), sent to a leader that
//! holds copies of some of its parts: [`parted`] items. The leader writes
//! it into its own store with [`PartedSink`], each part it is sent a part of
//! its own and each one it holds named again; a follower whose store keeps
//! no parts sends its snapshot as inline items ([`InlineParted`]).

#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::sync::{Arc, Mutex, PoisonError};

use wf_ports::consensus::log::{
    ConsensusLogError, SnapshotSink, SnapshotSource, SnapshotWrite, parted,
};

/// Which part of this member's copies each part of a follower's is.
pub(crate) type Mirror = HashMap<u64, u64>;

/// Where a parted stream's reading is.
enum At {
    /// Before an item's tag.
    Tag,
    /// Reading an item's header: its tag, the bytes so far and how many.
    Header(u8, Vec<u8>, usize),
    /// Inside inline bytes, with this many left.
    Inline(u64),
    /// Inside a part this member does not hold: its id, the bytes left and
    /// those read.
    Part(u64, u64, Vec<u8>),
}

fn invalid(problem: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, problem.to_owned())
}

fn number(bytes: &[u8]) -> io::Result<u64> {
    let bytes = <[u8; 8]>::try_from(bytes).map_err(|_| invalid("a cut parted item"))?;
    Ok(u64::from_be_bytes(bytes))
}

/// Largest single snapshot part accepted from a peer stream (256 MiB).
const MAX_PART_BYTES: u64 = 256 * 1024 * 1024;
/// Maximum upfront buffer pre-allocation for an incoming snapshot part (1 MiB)
/// so a truncated stream cannot force a large allocation before bytes arrive.
const MAX_PART_PREALLOC: usize = 1024 * 1024;

/// Writes a parted stream into `inner` as it arrives.
pub(super) struct PartedSink {
    inner: Box<dyn SnapshotSink>,
    at: At,
    /// Bytes still expected from the announced stream length.
    remaining: u64,
    /// The copies this member held when it asked.
    held: Mirror,
    /// The copies the snapshot names, for the next fetch.
    named: Arc<Mutex<Mirror>>,
}

impl PartedSink {
    pub(super) fn new(
        inner: Box<dyn SnapshotSink>,
        held: Mirror,
        named: Arc<Mutex<Mirror>>,
        remaining: u64,
    ) -> Self {
        Self {
            inner,
            at: At::Tag,
            remaining,
            held,
            named,
        }
    }

    fn consume(&mut self, bytes: u64) -> io::Result<()> {
        self.remaining = self
            .remaining
            .checked_sub(bytes)
            .ok_or_else(|| invalid("parted stream exceeded announced length"))?;
        Ok(())
    }

    fn name(&self, theirs: u64, ours: u64) {
        self.named
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(theirs, ours);
    }

    /// Takes what `bytes` holds of the current item; returns how many.
    fn take(&mut self, bytes: &[u8]) -> io::Result<usize> {
        match std::mem::replace(&mut self.at, At::Tag) {
            At::Tag => {
                let tag = *bytes.first().ok_or_else(|| invalid("an empty write"))?;
                self.consume(1)?;
                let wanted = match tag {
                    parted::INLINE => 4,
                    parted::HELD => 8,
                    parted::PART => 16,
                    _ => return Err(invalid("an unknown parted item")),
                };
                self.at = At::Header(tag, Vec::with_capacity(wanted), wanted);
                Ok(1)
            }
            At::Header(tag, mut header, wanted) => {
                let taken = wanted.saturating_sub(header.len()).min(bytes.len());
                self.consume(u64::try_from(taken).map_err(io::Error::other)?)?;
                header.extend_from_slice(bytes.get(..taken).unwrap_or_default());
                if header.len() < wanted {
                    self.at = At::Header(tag, header, wanted);
                } else {
                    self.headed(tag, &header)?;
                }
                Ok(taken)
            }
            At::Inline(left) => {
                let taken = usize::try_from(left).unwrap_or(usize::MAX).min(bytes.len());
                let taken_u64 = u64::try_from(taken).map_err(io::Error::other)?;
                self.consume(taken_u64)?;
                self.inner
                    .write_all(bytes.get(..taken).unwrap_or_default())?;
                let left = left.saturating_sub(taken_u64);
                self.at = if left == 0 { At::Tag } else { At::Inline(left) };
                Ok(taken)
            }
            At::Part(theirs, left, mut part) => {
                let taken = usize::try_from(left).unwrap_or(usize::MAX).min(bytes.len());
                let taken_u64 = u64::try_from(taken).map_err(io::Error::other)?;
                self.consume(taken_u64)?;
                part.extend_from_slice(bytes.get(..taken).unwrap_or_default());
                let left = left.saturating_sub(taken_u64);
                if left == 0 {
                    self.write_part(theirs, &part)?;
                } else {
                    self.at = At::Part(theirs, left, part);
                }
                Ok(taken)
            }
        }
    }

    /// Acts on an item whose header is read.
    fn headed(&mut self, tag: u8, header: &[u8]) -> io::Result<()> {
        match tag {
            parted::INLINE => {
                let length = <[u8; 4]>::try_from(header).map_err(|_| invalid("a cut item"))?;
                let length = u64::from(u32::from_be_bytes(length));
                if length > self.remaining {
                    return Err(invalid("inline item exceeds remaining stream length"));
                }
                if length > 0 {
                    self.at = At::Inline(length);
                }
            }
            parted::HELD => {
                let theirs = number(header)?;
                let ours = *self
                    .held
                    .get(&theirs)
                    .ok_or_else(|| invalid("a part this member does not hold"))?;
                if !self.inner.reuse(ours)? {
                    return Err(invalid("a part this member held is gone"));
                }
                self.name(theirs, ours);
            }
            _ => {
                let (theirs, length) = header
                    .split_at_checked(8)
                    .ok_or_else(|| invalid("a cut item"))?;
                let (theirs, length) = (number(theirs)?, number(length)?);
                if length > self.remaining || length > MAX_PART_BYTES {
                    return Err(invalid("part length exceeds remaining or maximum size"));
                }
                if length == 0 {
                    self.write_part(theirs, &[])?;
                } else {
                    let capacity = usize::try_from(length)
                        .map_err(io::Error::other)?
                        .min(MAX_PART_PREALLOC);
                    self.at = At::Part(theirs, length, Vec::with_capacity(capacity));
                }
            }
        }
        Ok(())
    }

    fn write_part(&mut self, theirs: u64, bytes: &[u8]) -> io::Result<()> {
        if let Some(ours) = self.inner.part(bytes)? {
            self.name(theirs, ours);
        }
        Ok(())
    }
}

impl Write for PartedSink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let mut done = 0;
        while let Some(rest) = bytes.get(done..).filter(|rest| !rest.is_empty()) {
            done = done.saturating_add(self.take(rest)?);
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

// Its parts come in the stream; nothing names them from outside.
impl SnapshotWrite for PartedSink {}

impl SnapshotSink for PartedSink {
    fn finish(self: Box<Self>) -> Result<u64, ConsensusLogError> {
        if !matches!(self.at, At::Tag) || self.remaining != 0 {
            return Err(ConsensusLogError::new(
                "a parted snapshot ended inside an item".to_owned(),
            ));
        }
        self.inner.finish()
    }
}

/// Bytes an inline item carries at most.
const INLINE_ITEM_BYTES: u64 = 1024 * 1024;

/// A snapshot sent as inline items, from a store that keeps no parts.
pub(super) struct InlineParted {
    inner: Box<dyn SnapshotSource>,
    /// The snapshot's bytes not given yet.
    left: u64,
    /// The current item's header and how much of it was given.
    header: [u8; 5],
    given: usize,
    /// The current item's bytes not given yet.
    item: u64,
    length: u64,
}

impl InlineParted {
    pub(super) fn new(inner: Box<dyn SnapshotSource>) -> io::Result<Self> {
        let left = inner.length();
        let items = left.div_ceil(INLINE_ITEM_BYTES);
        let length = items
            .checked_mul(5)
            .and_then(|headers| headers.checked_add(left))
            .ok_or_else(|| invalid("a snapshot too large"))?;
        Ok(Self {
            inner,
            left,
            header: [0; 5],
            given: 5,
            item: 0,
            length,
        })
    }
}

impl Read for InlineParted {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.item == 0 && self.given == self.header.len() {
            if self.left == 0 {
                // Read to its end, so its check runs.
                let mut after = [0; 1];
                return match self.inner.read(&mut after)? {
                    0 => Ok(0),
                    _ => Err(invalid("a snapshot longer than its length")),
                };
            }
            self.item = self.left.min(INLINE_ITEM_BYTES);
            let length = u32::try_from(self.item).map_err(io::Error::other)?;
            self.header = [parted::INLINE, 0, 0, 0, 0];
            if let Some(bytes) = self.header.get_mut(1..) {
                bytes.copy_from_slice(&length.to_be_bytes());
            }
            self.given = 0;
        }
        if let Some(rest) = self
            .header
            .get(self.given..)
            .filter(|rest| !rest.is_empty())
        {
            let given = rest.len().min(buffer.len());
            buffer
                .get_mut(..given)
                .unwrap_or_default()
                .copy_from_slice(rest.get(..given).unwrap_or_default());
            self.given = self.given.saturating_add(given);
            return Ok(given);
        }
        let wanted = usize::try_from(self.item)
            .unwrap_or(usize::MAX)
            .min(buffer.len());
        let read = self
            .inner
            .read(buffer.get_mut(..wanted).unwrap_or_default())?;
        if read == 0 {
            return Err(invalid("a snapshot shorter than its length"));
        }
        let read_bytes = u64::try_from(read).map_err(io::Error::other)?;
        self.item = self.item.saturating_sub(read_bytes);
        self.left = self.left.saturating_sub(read_bytes);
        Ok(read)
    }
}

impl SnapshotSource for InlineParted {
    fn length(&self) -> u64 {
        self.length
    }
}
