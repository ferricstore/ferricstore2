//! A finished group snapshot being read (ADR-018, ADR-022): its items in
//! order, each named part's bytes in its place, the stored body's digest
//! checked at its end and each part's CRC at the part's end. Read parted
//! (ADR-023), it gives its items as stored, with the bytes of the parts the
//! reader does not hold.

use std::collections::HashSet;
use std::fs::File;
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::os::unix::fs::FileExt;
use std::sync::Arc;

use sha2::{Digest, Sha256};
use wf_ports::consensus::log::{SnapshotSource, parted};

use super::parts::{PartReader, Parts};
use super::{DIGEST_BYTES, HEADER_BYTES, INLINE, MAGIC, PART, corrupt};

/// Where a source is in its body.
enum At {
    /// At its end, its digest checked.
    End,
    /// Between items.
    Item,
    /// Inside an inline item, with this many bytes left.
    Inline(u64),
    /// Inside a named part.
    Part(PartReader),
    /// Giving a parted item's header, from this byte on, then going on.
    Emit(Vec<u8>, usize, Box<At>),
}

/// A finished snapshot being read.
pub(super) struct Source {
    pub(super) id: u64,
    pub(super) input: BufReader<io::Take<File>>,
    pub(super) digest: Sha256,
    pub(super) expected: [u8; 32],
    pub(super) stored: u64,
    pub(super) inlined: u64,
    /// Stored body bytes not read yet.
    pub(super) left: u64,
    at: At,
    parts: Arc<Parts>,
    /// The parts it names, held while it is open.
    named: Vec<u64>,
    /// Read parted: the parts the reader holds.
    held: Option<HashSet<u64>>,
    /// The bytes it gives.
    length: u64,
}

/// The header of snapshot file `file`, which must be snapshot `id`: its
/// stored and inlined lengths and its digest.
fn header(file: &File, id: u64) -> io::Result<(u64, u64, [u8; 32])> {
    let mut header = [0; 32];
    file.read_exact_at(&mut header, 0)?;
    let (magic, rest) = header.split_first_chunk::<8>().ok_or_else(|| corrupt(id))?;
    let (named, rest) = rest.split_first_chunk::<8>().ok_or_else(|| corrupt(id))?;
    let (stored, inlined) = rest.split_first_chunk::<8>().ok_or_else(|| corrupt(id))?;
    let inlined = <[u8; 8]>::try_from(inlined).map_err(|_| corrupt(id))?;
    let stored = u64::from_be_bytes(*stored);
    let whole = HEADER_BYTES
        .checked_add(stored)
        .and_then(|bytes| bytes.checked_add(DIGEST_BYTES));
    if magic != MAGIC || u64::from_be_bytes(*named) != id || whole != Some(file.metadata()?.len()) {
        return Err(corrupt(id));
    }
    let mut expected = [0; 32];
    file.read_exact_at(&mut expected, HEADER_BYTES.saturating_add(stored))?;
    Ok((stored, u64::from_be_bytes(inlined), expected))
}

/// The parts snapshot file `file` (snapshot `id`) names, in order.
pub(super) fn references(file: &File, id: u64) -> io::Result<Vec<u64>> {
    let (stored, _, _) = header(file, id)?;
    let end = HEADER_BYTES.saturating_add(stored);
    let mut at = HEADER_BYTES;
    let mut named = Vec::new();
    while at < end {
        let mut tag = [0; 1];
        file.read_exact_at(&mut tag, at)?;
        at = at.saturating_add(1);
        match tag {
            [INLINE] => {
                let mut length = [0; 4];
                file.read_exact_at(&mut length, at)?;
                at = at
                    .saturating_add(4)
                    .saturating_add(u64::from(u32::from_be_bytes(length)));
            }
            [PART] => {
                let mut part = [0; 8];
                file.read_exact_at(&mut part, at)?;
                at = at.saturating_add(8);
                named.push(u64::from_be_bytes(part));
            }
            _ => return Err(corrupt(id)),
        }
    }
    if at == end {
        Ok(named)
    } else {
        Err(corrupt(id))
    }
}

impl Source {
    /// Opens snapshot `id` from `file`, holding the parts it names.
    pub(super) fn open(mut file: File, id: u64, parts: Arc<Parts>) -> io::Result<Self> {
        let (stored, inlined, expected) = header(&file, id)?;
        let named = references(&file, id)?;
        parts.hold(&named);
        let mut digest = Sha256::new();
        digest.update(MAGIC);
        digest.update(id.to_be_bytes());
        file.seek(SeekFrom::Start(HEADER_BYTES))?;
        Ok(Self {
            id,
            input: BufReader::with_capacity(1024 * 1024, file.take(stored)),
            digest,
            expected,
            stored,
            inlined,
            left: stored,
            at: At::Item,
            parts,
            named,
            held: None,
            length: inlined,
        })
    }

    /// Opens snapshot `id` from `file` parted, for a reader holding the
    /// parts `held`.
    pub(super) fn open_parted(
        file: File,
        id: u64,
        parts: Arc<Parts>,
        held: &[u64],
    ) -> io::Result<Self> {
        let mut source = Self::open(file, id, parts)?;
        let held: HashSet<u64> = held.iter().copied().collect();
        let mut length = source.stored;
        for part in source.named.iter().filter(|part| !held.contains(part)) {
            let bytes = source.parts.length(*part)?.ok_or_else(|| corrupt(id))?;
            length = length
                .checked_add(8)
                .and_then(|length| length.checked_add(bytes))
                .ok_or_else(|| corrupt(id))?;
        }
        source.held = Some(held);
        source.length = length;
        Ok(source)
    }

    /// Reads stored body bytes, into the digest.
    fn body(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let read = self.input.read(buffer)?;
        if read == 0 {
            return Err(corrupt(self.id));
        }
        self.digest.update(buffer.get(..read).unwrap_or_default());
        self.left = self
            .left
            .checked_sub(u64::try_from(read).map_err(io::Error::other)?)
            .ok_or_else(|| corrupt(self.id))?;
        Ok(read)
    }

    fn body_exact(&mut self, buffer: &mut [u8]) -> io::Result<()> {
        let mut filled = 0;
        while let Some(rest) = buffer.get_mut(filled..).filter(|rest| !rest.is_empty()) {
            filled = filled.saturating_add(self.body(rest)?);
        }
        Ok(())
    }

    /// Reads the next item's header; `false` at the body's end, once its
    /// digest holds.
    fn next_item(&mut self) -> io::Result<bool> {
        if self.left == 0 {
            let mut digest = std::mem::take(&mut self.digest);
            digest.update(self.stored.to_be_bytes());
            digest.update(self.inlined.to_be_bytes());
            return if digest.finalize().as_slice() == self.expected {
                Ok(false)
            } else {
                Err(corrupt(self.id))
            };
        }
        let mut tag = [0; 1];
        self.body_exact(&mut tag)?;
        self.at = match tag {
            [INLINE] => {
                let mut length = [0; 4];
                self.body_exact(&mut length)?;
                let inline = At::Inline(u64::from(u32::from_be_bytes(length)));
                self.parted(&[parted::INLINE], &length, inline)
            }
            [PART] => {
                let mut part = [0; 8];
                self.body_exact(&mut part)?;
                let id = u64::from_be_bytes(part);
                if !self.named.contains(&id) {
                    return Err(corrupt(self.id));
                }
                if self.held.as_ref().is_some_and(|held| held.contains(&id)) {
                    self.parted(&[parted::HELD], &part, At::Item)
                } else {
                    let reader = self.parts.reader(id)?;
                    let mut header = part.to_vec();
                    header.extend_from_slice(&reader.left().to_be_bytes());
                    self.parted(&[parted::PART], &header, At::Part(reader))
                }
            }
            _ => return Err(corrupt(self.id)),
        };
        Ok(true)
    }

    /// `then`, after a parted item's header (`tag` and `rest`) when read
    /// parted.
    fn parted(&self, tag: &[u8], rest: &[u8], then: At) -> At {
        if self.held.is_none() {
            return then;
        }
        let mut header = tag.to_vec();
        header.extend_from_slice(rest);
        At::Emit(header, 0, Box::new(then))
    }
}

impl Source {
    /// One step through the body: `Some` with the bytes read into
    /// `buffer` (none at the end), `None` to step again.
    fn step(&mut self, buffer: &mut [u8]) -> io::Result<Option<usize>> {
        match std::mem::replace(&mut self.at, At::Item) {
            At::End => {
                self.at = At::End;
                Ok(Some(0))
            }
            At::Item => {
                let more = self.next_item()?;
                if !more {
                    self.at = At::End;
                }
                Ok((!more).then_some(0))
            }
            At::Inline(0) => Ok(None),
            At::Inline(left) => {
                let wanted = usize::try_from(left)
                    .unwrap_or(usize::MAX)
                    .min(buffer.len());
                let read = self.body(buffer.get_mut(..wanted).unwrap_or_default())?;
                let read_bytes = u64::try_from(read).map_err(io::Error::other)?;
                self.at = At::Inline(left.saturating_sub(read_bytes));
                Ok(Some(read))
            }
            At::Part(mut part) => {
                let read = part.read(buffer)?;
                if read == 0 {
                    return Ok(None);
                }
                self.at = At::Part(part);
                Ok(Some(read))
            }
            At::Emit(header, from, then) => {
                let rest = header.get(from..).unwrap_or_default();
                let read = rest.len().min(buffer.len());
                buffer
                    .get_mut(..read)
                    .unwrap_or_default()
                    .copy_from_slice(rest.get(..read).unwrap_or_default());
                let next = from.saturating_add(read);
                self.at = if next < header.len() {
                    At::Emit(header, next, then)
                } else {
                    *then
                };
                Ok(Some(read))
            }
        }
    }
}

impl Read for Source {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        loop {
            if let Some(read) = self.step(buffer)? {
                return Ok(read);
            }
        }
    }
}

impl SnapshotSource for Source {
    fn length(&self) -> u64 {
        self.length
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        self.parts.release(&self.named);
    }
}
