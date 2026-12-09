//! Queued batches for the group log: either owned record buffers or
//! fixed-prefix + shared-body records (zero-copy entry log appends).

use std::sync::Arc;

/// Length of an entry log record header (`'E'`, term, node, index).
pub(in super::super) const PREFIX_BYTES: usize = 25;

/// One record borrowed from a [`Batch`].
#[derive(Clone, Copy)]
pub(super) enum RecordRef<'a> {
    /// One contiguous slice.
    Slice(&'a [u8]),
    /// A fixed prefix followed by a shared body slice.
    Prefixed(&'a [u8; PREFIX_BYTES], &'a [u8]),
}

impl RecordRef<'_> {
    /// Total byte length of this record.
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Slice(bytes) => bytes.len(),
            Self::Prefixed(prefix, body) => prefix.len().saturating_add(body.len()),
        }
    }
}

/// One queued batch of records.
pub(super) enum Batch {
    /// Owned record buffers (`GroupLog::append_batch`).
    Owned(Vec<Vec<u8>>),
    /// Fixed-prefix + shared-body records (`EntryLog::append`).
    Prefixed(Vec<([u8; PREFIX_BYTES], Arc<[u8]>)>),
}

impl Batch {
    /// Whether the batch is non-empty and every record and total payload fit
    /// within `limits`.
    pub(super) fn validate(
        &self,
        max_record_bytes: usize,
        max_block_bytes: usize,
    ) -> Result<(), super::GroupLogError> {
        if self.len() == 0 {
            return Err(super::GroupLogError::EmptyBatch);
        }
        let fits = match self {
            Self::Owned(records) => records
                .iter()
                .all(|record| record.len() <= max_record_bytes),
            Self::Prefixed(records) => records.iter().all(|(prefix, body)| {
                prefix
                    .len()
                    .checked_add(body.len())
                    .is_some_and(|len| len <= max_record_bytes)
            }),
        };
        if !fits
            || super::block::batch_fits(self.iter().map(|r| r.len()), max_block_bytes) != Some(true)
        {
            return Err(super::GroupLogError::TooLarge);
        }
        Ok(())
    }

    /// Number of records in this batch.
    pub(super) const fn len(&self) -> usize {
        match self {
            Self::Owned(records) => records.len(),
            Self::Prefixed(records) => records.len(),
        }
    }

    /// Record bytes plus each record's 4-byte length prefix.
    pub(super) fn queued_bytes(&self) -> usize {
        match self {
            Self::Owned(records) => records.iter().fold(0_usize, |total, record| {
                total.saturating_add(record.len()).saturating_add(4)
            }),
            Self::Prefixed(records) => records.iter().fold(0_usize, |total, (prefix, body)| {
                total
                    .saturating_add(prefix.len())
                    .saturating_add(body.len())
                    .saturating_add(4)
            }),
        }
    }

    /// Payload bytes of this batch (length prefixes included), or `None` on overflow.
    pub(super) fn payload_bytes(&self) -> Option<usize> {
        match self {
            Self::Owned(records) => records.iter().try_fold(0_usize, |total, record| {
                total.checked_add(record.len().checked_add(4)?)
            }),
            Self::Prefixed(records) => records.iter().try_fold(0_usize, |total, (prefix, body)| {
                let len = prefix.len().checked_add(body.len())?;
                total.checked_add(len.checked_add(4)?)
            }),
        }
    }

    /// Iterates the records of this batch without copying.
    pub(super) fn iter(&self) -> BatchIter<'_> {
        match self {
            Self::Owned(records) => BatchIter::Owned(records.iter()),
            Self::Prefixed(records) => BatchIter::Prefixed(records.iter()),
        }
    }
}

/// Iterator over [`RecordRef`] items in a [`Batch`].
pub(super) enum BatchIter<'a> {
    Owned(std::slice::Iter<'a, Vec<u8>>),
    Prefixed(std::slice::Iter<'a, ([u8; PREFIX_BYTES], Arc<[u8]>)>),
}

impl<'a> Iterator for BatchIter<'a> {
    type Item = RecordRef<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Owned(iter) => iter.next().map(|record| RecordRef::Slice(record)),
            Self::Prefixed(iter) => iter
                .next()
                .map(|(prefix, body)| RecordRef::Prefixed(prefix, body)),
        }
    }
}
