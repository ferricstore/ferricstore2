//! A pack being filled.

use std::collections::HashMap;

use super::bytes::{self, frame};
use super::filter::Filter;
use super::index::{Entry, Index, Place};
use super::{BLOCK_BYTES, DATA_MAGIC, Flow, PackError, ZSTD_LEVEL, write_flow};

/// What a pack says of itself beside its objects.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Summary {
    /// How many Flows it has.
    pub flows: u64,
    /// How long they are before they are compressed.
    pub raw_bytes: u64,
    /// How long the object of the Flows is.
    pub data_bytes: u64,
    /// How long the object of the index is.
    pub index_bytes: u64,
    /// How much of the index, from its first byte, has the filter.
    pub filter_bytes: u64,
    /// When the first and the last of them finished.
    pub finished_ms: (u64, u64),
    /// Their types, in the order they came.
    pub types: Vec<Vec<u8>>,
}

/// A pack, ready to be stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Packed {
    /// The object of the Flows.
    pub data: Vec<u8>,
    /// The object of the index.
    pub index: Vec<u8>,
    /// What is known of both.
    pub summary: Summary,
}

/// Names by number, in the order they came.
#[derive(Default)]
struct Names(HashMap<Vec<u8>, u32>, Vec<Vec<u8>>);

impl Names {
    fn number(&mut self, name: &[u8]) -> Result<u32, PackError> {
        if let Some(number) = self.0.get(name) {
            return Ok(*number);
        }
        let number = bytes::int(self.1.len())?;
        self.0.insert(name.to_vec(), number);
        self.1.push(name.to_vec());
        Ok(number)
    }
}

/// A pack being filled, a block at a time.
pub struct Packer {
    data: Vec<u8>,
    /// What the open block holds.
    block: Vec<u8>,
    blocks: Vec<Place>,
    entries: Vec<Entry>,
    types: Names,
    states: Names,
    summary: Summary,
}

impl Default for Packer {
    fn default() -> Self {
        Self::new()
    }
}

fn long(length: usize) -> u64 {
    u64::try_from(length).unwrap_or(u64::MAX)
}

impl Packer {
    /// An empty pack.
    #[must_use]
    pub fn new() -> Self {
        Self {
            data: DATA_MAGIC.to_vec(),
            block: Vec::new(),
            blocks: Vec::new(),
            entries: Vec::new(),
            types: Names::default(),
            states: Names::default(),
            summary: Summary {
                finished_ms: (u64::MAX, 0),
                ..Summary::default()
            },
        }
    }

    /// How many Flows it has.
    #[must_use]
    pub const fn flows(&self) -> usize {
        self.entries.len()
    }

    /// How long they are before they are compressed.
    #[must_use]
    pub const fn raw_bytes(&self) -> u64 {
        self.summary.raw_bytes
    }

    /// Takes one more Flow.
    ///
    /// # Errors
    /// A Flow of 4 GiB, or as many Flows; the pack is of no use then.
    pub fn add(&mut self, flow: &Flow<'_>) -> Result<(), PackError> {
        let start = self.block.len();
        write_flow(&mut self.block, flow)?;
        let length = self.block.len().saturating_sub(start);
        let entry = Entry {
            partition: flow.partition.to_vec(),
            id: flow.id.to_vec(),
            flow_type: self.types.number(flow.about.flow_type)?,
            state: self.states.number(flow.about.state)?,
            created_at_ms: flow.about.created_at_ms,
            finished_at_ms: flow.about.finished_at_ms,
            version: flow.about.version,
            block: bytes::int(self.blocks.len())?,
            offset: bytes::int(start)?,
            length: bytes::int(length)?,
        };
        let summary = &mut self.summary;
        summary.flows = summary.flows.saturating_add(1);
        summary.raw_bytes = summary.raw_bytes.saturating_add(long(length));
        let (first, last) = summary.finished_ms;
        let finished = entry.finished_at_ms;
        summary.finished_ms = (first.min(finished), last.max(finished));
        self.entries.push(entry);
        if self.block.len() >= BLOCK_BYTES {
            self.close()?;
        }
        Ok(())
    }

    /// Compresses the open block.
    fn close(&mut self) -> Result<(), PackError> {
        let stored = zstd::bulk::compress(&self.block, ZSTD_LEVEL).map_err(|_| PackError::Full)?;
        let from = long(self.data.len());
        let length = frame(&mut self.data, &stored, self.block.len())?;
        self.blocks.push(Place { from, length });
        self.block.clear();
        Ok(())
    }

    /// The two objects.
    ///
    /// # Errors
    /// No Flow, or more than a pack has room for.
    pub fn finish(mut self) -> Result<Packed, PackError> {
        if self.entries.is_empty() {
            return Err(PackError::Full);
        }
        if !self.block.is_empty() {
            self.close()?;
        }
        let keys = self.entries.iter();
        let keys = keys.map(|entry| (entry.partition.as_slice(), entry.id.as_slice()));
        let filter = Filter::of(self.entries.len(), keys);
        let mut index = Vec::new();
        let filter_bytes = filter.write(&mut index)?;
        let types = self.types.1.clone();
        let mut entries = Index {
            types: self.types.1,
            states: self.states.1,
            blocks: self.blocks,
            entries: self.entries,
        };
        entries.write(&mut index)?;
        let summary = Summary {
            data_bytes: long(self.data.len()),
            index_bytes: long(index.len()),
            filter_bytes: u64::from(filter_bytes),
            types,
            ..self.summary
        };
        Ok(Packed {
            data: self.data,
            index,
            summary,
        })
    }
}
