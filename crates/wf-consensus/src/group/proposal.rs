//! A round's bytes as one shared copy (ADR-018): a proposal holds its
//! entry as the entry log keeps it, so logging it, reading it back for a
//! member's replication or for the machine, and cloning it copy no bytes.

use std::fmt;
use std::sync::Arc;

use super::codec;

/// An entry's application bytes: one shard round's changes. It holds the
/// whole entry as the log keeps it (its kind, then the bytes), shared.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Proposal(Arc<[u8]>);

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

    /// The proposal an entry of the log holds; `entry` is its kind and
    /// bytes, the kind checked by the caller.
    pub(super) const fn from_entry(entry: Arc<[u8]>) -> Self {
        Self(entry)
    }

    /// The entry as the log keeps it: its kind, then the bytes.
    pub(super) const fn entry(&self) -> &Arc<[u8]> {
        &self.0
    }

    /// The proposal's bytes.
    #[must_use]
    pub fn bytes(&self) -> &[u8] {
        self.0.get(1..).unwrap_or_default()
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
