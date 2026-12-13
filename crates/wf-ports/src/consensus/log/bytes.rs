//! Shared immutable byte slices for consensus log entries and committed
//! proposals (ADR-018), allowing a leader's round buffer or a follower's
//! received RPC frame to back one or many entries without copying.

use std::fmt;
use std::ops::Deref;
use std::sync::Arc;

/// Immutable shared byte slice backing one or more consensus log entries
/// (zero-copy sliced view over a single `Arc<Vec<u8>>`).
#[derive(Clone)]
pub struct EntryBytes {
    buf: Arc<Vec<u8>>,
    offset: usize,
    len: usize,
}

impl EntryBytes {
    /// Wraps `bytes` in a shared allocation without copying.
    #[must_use]
    pub fn from_vec(bytes: Vec<u8>) -> Self {
        let len = bytes.len();
        Self {
            buf: Arc::new(bytes),
            offset: 0,
            len,
        }
    }

    /// Copies `bytes` once into a shared allocation.
    #[must_use]
    pub fn from_slice(bytes: &[u8]) -> Self {
        Self::from_vec(bytes.to_vec())
    }

    /// Slices `[offset..offset + len]` out of `buf` (clamped safely to `buf.len()`).
    #[must_use]
    pub fn sliced(buf: Arc<Vec<u8>>, offset: usize, len: usize) -> Self {
        let clamped_offset = offset.min(buf.len());
        let max_len = buf.len().saturating_sub(clamped_offset);
        Self {
            buf,
            offset: clamped_offset,
            len: len.min(max_len),
        }
    }

    /// Returns a zero-copy sub-slice `[start..start + len]` relative to `self`.
    #[must_use]
    pub fn slice(&self, start: usize, len: usize) -> Self {
        let rel = start.min(self.len);
        let max_len = self.len.saturating_sub(rel);
        Self {
            buf: Arc::clone(&self.buf),
            offset: self.offset.saturating_add(rel),
            len: len.min(max_len),
        }
    }

    /// Returns a zero-copy tail slice starting at `extra_offset`.
    #[must_use]
    pub fn slice_from(&self, extra_offset: usize) -> Self {
        let rel = extra_offset.min(self.len);
        Self {
            buf: Arc::clone(&self.buf),
            offset: self.offset.saturating_add(rel),
            len: self.len.saturating_sub(rel),
        }
    }

    /// Consumes `self` and advances its start by `extra_offset` with zero
    /// `Arc::clone`.
    #[must_use]
    pub fn into_slice_from(mut self, extra_offset: usize) -> Self {
        let rel = extra_offset.min(self.len);
        self.offset = self.offset.saturating_add(rel);
        self.len = self.len.saturating_sub(rel);
        self
    }

    /// Whether `self` and `other` share the same backing `Arc<Vec<u8>>`.
    #[must_use]
    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.buf, &other.buf)
    }

    /// Borrows the entry bytes.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        let end = self.offset.saturating_add(self.len);
        self.buf.get(self.offset..end).unwrap_or_default()
    }

    /// Byte length of this entry slice.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Whether this entry slice is empty.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl fmt::Debug for EntryBytes {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_list().entries(self.as_slice()).finish()
    }
}

impl Deref for EntryBytes {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl AsRef<[u8]> for EntryBytes {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl PartialEq for EntryBytes {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for EntryBytes {}

impl From<Vec<u8>> for EntryBytes {
    fn from(bytes: Vec<u8>) -> Self {
        Self::from_vec(bytes)
    }
}

impl From<&[u8]> for EntryBytes {
    fn from(bytes: &[u8]) -> Self {
        Self::from_slice(bytes)
    }
}

impl From<Arc<[u8]>> for EntryBytes {
    fn from(bytes: Arc<[u8]>) -> Self {
        Self::from_slice(&bytes)
    }
}

/// Shared bytes of one committed proposal (ADR-018): slices an existing
/// shared log entry without copying its bytes on followers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedProposal(EntryBytes);

impl CommittedProposal {
    /// Slices `bytes` starting at `offset` with zero copy and zero `Arc::clone`.
    #[must_use]
    pub fn from_entry_bytes(bytes: EntryBytes, offset: usize) -> Self {
        Self(bytes.into_slice_from(offset))
    }

    /// Slices `bytes` starting at `offset` (clamped to `bytes.len()`).
    #[must_use]
    pub fn sliced(bytes: &[u8], offset: usize) -> Self {
        let offset = offset.min(bytes.len());
        Self(EntryBytes::from_slice(
            bytes.get(offset..).unwrap_or_default(),
        ))
    }

    /// Wraps `bytes` from offset 0.
    #[must_use]
    pub fn new(bytes: &[u8]) -> Self {
        Self(EntryBytes::from_slice(bytes))
    }

    /// Borrows the proposal bytes.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        self.0.as_slice()
    }

    /// Returns a zero-copy sub-slice `[start..start + len]` relative to this
    /// proposal's body.
    #[must_use]
    pub fn subslice(&self, start: usize, len: usize) -> EntryBytes {
        self.0.slice(start, len)
    }

    /// Whether `self` shares the same backing allocation as `other`.
    #[must_use]
    pub fn shares_backing(&self, other: &EntryBytes) -> bool {
        self.0.ptr_eq(other)
    }
}
