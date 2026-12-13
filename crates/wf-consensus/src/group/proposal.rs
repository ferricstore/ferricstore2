//! A round's bytes as one shared copy (ADR-018): a proposal holds its
//! entry as the entry log keeps it, so logging it, reading it back for a
//! member's replication or for the machine, and cloning it copy no bytes.

use std::fmt;

use wf_ports::consensus::log::EntryBytes;

use super::codec;

/// Leading header bytes of a proposal entry (`[NORMAL: 1][epoch: 8]`).
pub const ENTRY_PREFIX_BYTES: usize = 9;

/// An entry's application bytes: one shard round's changes. It holds the
/// whole entry as the log keeps it (its kind, then the bytes), shared.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Proposal(EntryBytes);

impl Proposal {
    /// A proposal of `bytes`.
    #[must_use]
    pub fn new(bytes: &[u8]) -> Self {
        Self::of(&[bytes])
    }

    /// A proposal of `parts`, one after another.
    pub(super) fn of(parts: &[&[u8]]) -> Self {
        Self(codec::normal(parts))
    }

    /// Wraps an already-prefixed `[NORMAL: 1][epoch: 8][body...]` buffer
    /// directly without copying; returns `None` if the prefix is malformed.
    #[must_use]
    pub fn from_prefixed_vec(bytes: Vec<u8>) -> Option<Self> {
        if bytes.len() < ENTRY_PREFIX_BYTES || bytes.first() != Some(&codec::NORMAL) {
            return None;
        }
        Some(Self(EntryBytes::from_vec(bytes)))
    }

    /// The proposal an entry of the log holds; `entry` is its kind and
    /// bytes, the kind checked by the caller.
    pub(super) const fn from_entry(entry: EntryBytes) -> Self {
        Self(entry)
    }

    /// The entry as the log keeps it: its kind, then the bytes.
    pub(super) const fn entry(&self) -> &EntryBytes {
        &self.0
    }

    /// Consumes the proposal and returns its shared entry bytes by value.
    pub(super) fn into_entry(self) -> EntryBytes {
        self.0
    }

    /// The proposal's bytes.
    #[must_use]
    pub fn bytes(&self) -> &[u8] {
        self.0.as_slice().get(1..).unwrap_or_default()
    }
}

impl Default for Proposal {
    fn default() -> Self {
        Self::new(&[])
    }
}

impl fmt::Display for Proposal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "proposal of {} bytes", self.bytes().len())
    }
}
