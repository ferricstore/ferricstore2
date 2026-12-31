//! Where each Flow of a pack is, and what it is.

use std::ops::Range;

use super::bytes::{self, Reader, frame, put, unframed};
use super::{INDEX_MAGIC, PackError, ZSTD_LEVEL, zstd_read};

/// A block of a pack: where it begins and how long it is, frame included.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Place {
    /// Its first byte in the object of the Flows.
    pub from: u64,
    /// How many there are.
    pub length: u32,
}

impl Place {
    /// The bytes to read.
    #[must_use]
    pub fn range(&self) -> Range<usize> {
        let from = usize::try_from(self.from).unwrap_or(usize::MAX);
        let length = usize::try_from(self.length).unwrap_or(usize::MAX);
        from..from.saturating_add(length)
    }
}

/// A Flow of an index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    /// Its partition, as the node writes one.
    pub partition: Vec<u8>,
    /// Its id.
    pub id: Vec<u8>,
    /// Its type, by number: see [`Index::flow_type`].
    pub flow_type: u32,
    /// Its last state, by number: see [`Index::state`].
    pub state: u32,
    /// When it was created.
    pub created_at_ms: u64,
    /// When it changed last.
    pub finished_at_ms: u64,
    /// How often it changed.
    pub version: u64,
    /// The number of its block.
    pub(super) block: u32,
    /// Where it is in what the block holds.
    pub(super) offset: u32,
    pub(super) length: u32,
}

impl Entry {
    /// What entries are in order by: the newest of one key is its last.
    fn order(&self) -> (&[u8], &[u8], u64, u64) {
        let key = (self.partition.as_slice(), self.id.as_slice());
        (key.0, key.1, self.finished_at_ms, self.version)
    }

    fn write(&self, out: &mut Vec<u8>) -> Result<(), PackError> {
        put(out, &self.partition)?;
        put(out, &self.id)?;
        for number in [self.flow_type, self.state] {
            out.extend_from_slice(&number.to_be_bytes());
        }
        for number in [self.created_at_ms, self.finished_at_ms, self.version] {
            out.extend_from_slice(&number.to_be_bytes());
        }
        for number in [self.block, self.offset, self.length] {
            out.extend_from_slice(&number.to_be_bytes());
        }
        Ok(())
    }

    fn read(reader: &mut Reader<'_>) -> Option<Self> {
        Some(Self {
            partition: reader.bytes()?.to_vec(),
            id: reader.bytes()?.to_vec(),
            flow_type: reader.int()?,
            state: reader.int()?,
            created_at_ms: reader.long()?,
            finished_at_ms: reader.long()?,
            version: reader.long()?,
            block: reader.int()?,
            offset: reader.int()?,
            length: reader.int()?,
        })
    }
}

/// The index of a pack.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Index {
    pub(super) types: Vec<Vec<u8>>,
    pub(super) states: Vec<Vec<u8>>,
    pub(super) blocks: Vec<Place>,
    /// By partition, id and time.
    pub(super) entries: Vec<Entry>,
}

/// A list of `each`, its count in front.
fn list<T>(
    reader: &mut Reader<'_>,
    mut each: impl FnMut(&mut Reader<'_>) -> Option<T>,
) -> Option<Vec<T>> {
    let count = reader.int()?;
    (0..count).map(|_| each(reader)).collect()
}

impl Index {
    /// Every Flow, by partition, id and time.
    #[must_use]
    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }

    /// The name of an entry's type.
    #[must_use]
    pub fn flow_type(&self, entry: &Entry) -> &[u8] {
        let name = usize::try_from(entry.flow_type).ok();
        name.and_then(|name| self.types.get(name))
            .map_or(&[], Vec::as_slice)
    }

    /// The name of an entry's last state.
    #[must_use]
    pub fn state(&self, entry: &Entry) -> &[u8] {
        let name = usize::try_from(entry.state).ok();
        name.and_then(|name| self.states.get(name))
            .map_or(&[], Vec::as_slice)
    }

    /// Where the block of an entry is.
    #[must_use]
    pub fn place(&self, entry: &Entry) -> Option<Place> {
        let block = usize::try_from(entry.block).ok()?;
        self.blocks.get(block).copied()
    }

    /// The newest Flow of this key.
    #[must_use]
    pub fn find(&self, partition: &[u8], id: &[u8]) -> Option<&Entry> {
        let after = self.entries.partition_point(|entry| {
            (entry.partition.as_slice(), entry.id.as_slice()) <= (partition, id)
        });
        let last = self.entries.get(after.checked_sub(1)?)?;
        (last.partition == partition && last.id == id).then_some(last)
    }

    /// About how many bytes it takes in memory.
    #[must_use]
    pub fn weight(&self) -> usize {
        let each = self.entries.iter().map(|entry| {
            let names = entry.partition.len().saturating_add(entry.id.len());
            names.saturating_add(size_of::<Entry>())
        });
        each.fold(size_of::<Self>(), usize::saturating_add)
    }

    /// Adds it to `index`, after the filter.
    pub(super) fn write(&mut self, index: &mut Vec<u8>) -> Result<(), PackError> {
        self.entries.sort_by(|a, b| a.order().cmp(&b.order()));
        let mut raw = Vec::new();
        for names in [&self.types, &self.states] {
            raw.extend_from_slice(&bytes::int(names.len())?.to_be_bytes());
            names.iter().try_for_each(|name| put(&mut raw, name))?;
        }
        raw.extend_from_slice(&bytes::int(self.blocks.len())?.to_be_bytes());
        for block in &self.blocks {
            raw.extend_from_slice(&block.from.to_be_bytes());
            raw.extend_from_slice(&block.length.to_be_bytes());
        }
        raw.extend_from_slice(&bytes::int(self.entries.len())?.to_be_bytes());
        for entry in &self.entries {
            entry.write(&mut raw)?;
        }
        let stored = zstd::bulk::compress(&raw, ZSTD_LEVEL).map_err(|_| PackError::Full)?;
        frame(index, &stored, raw.len()).map(drop)
    }

    /// The index in the whole of its object.
    ///
    /// # Errors
    /// Bytes that are not what was written.
    pub fn read(index: &[u8]) -> Result<Self, PackError> {
        let rest = index.strip_prefix(&INDEX_MAGIC).ok_or(PackError::Form)?;
        let (rest, _filter) = unframed(rest)?;
        let (_, entries) = unframed(rest)?;
        let raw = zstd_read(entries.stored, entries.length)?;
        let mut reader = Reader(&raw);
        let read = |reader: &mut Reader<'_>| {
            let name = |reader: &mut Reader<'_>| reader.bytes().map(<[u8]>::to_vec);
            let block = |reader: &mut Reader<'_>| {
                Some(Place {
                    from: reader.long()?,
                    length: reader.int()?,
                })
            };
            Some(Self {
                types: list(reader, name)?,
                states: list(reader, name)?,
                blocks: list(reader, block)?,
                entries: list(reader, Entry::read)?,
            })
        };
        let found = read(&mut reader).ok_or(PackError::Damaged)?;
        let whole = reader.0.is_empty();
        whole.then_some(found).ok_or(PackError::Damaged)
    }
}
