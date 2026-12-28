//! The values of Flows in memory that are in the cold files (ADR-016 phase
//! D, ADR-029), counted in bytes: each is written once more, in its Flow's
//! own image, when the Flow finishes, so the disk needs room for it
//! (ADR-054). And the files no Flow is in any more, which go with the next
//! snapshot.

use std::io;
use std::sync::atomic::Ordering;

use super::{ColdStore, lock};

impl ColdStore {
    /// Counts a value of `length` bytes that a Flow in memory has here; its
    /// hold on its file is counted already.
    pub fn value_kept(&self, length: u32) {
        self.values.fetch_add(u64::from(length), Ordering::Relaxed);
    }

    /// The Flow has the value of `length` bytes in `file` no more: releases
    /// its hold.
    ///
    /// # Errors
    /// As [`Self::release`].
    pub fn value_gone(&self, file: u64, length: u32) -> io::Result<()> {
        self.values.fetch_sub(u64::from(length), Ordering::Relaxed);
        self.release(file, 1)
    }

    /// The bytes of the values Flows in memory have here.
    #[must_use]
    pub fn value_bytes(&self) -> u64 {
        self.values.load(Ordering::Relaxed)
    }

    /// Counts `bytes` the writer thread is sent.
    pub(super) fn sent(&self, bytes: usize) {
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        self.waiting.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Counts `bytes` of them out: they are on the disk, or will not be.
    pub(super) fn written(&self, bytes: usize) {
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        self.waiting.fetch_sub(bytes, Ordering::Relaxed);
    }

    /// The bytes on their way to the disk: the writer thread was sent them and
    /// has not synced them.
    #[must_use]
    pub fn waiting_bytes(&self) -> u64 {
        self.waiting.load(Ordering::Relaxed)
    }

    /// The bytes of the unused files that wait for a snapshot.
    #[must_use]
    pub fn unused_bytes(&self) -> u64 {
        let waiting: Vec<u64> = lock(&self.files)
            .usage
            .iter()
            .filter(|(_, usage)| usage.sealed && usage.stubs == 0 && usage.unused_since.is_some())
            .map(|(file, _)| *file)
            .collect();
        waiting
            .into_iter()
            .filter_map(|file| std::fs::metadata(self.path(file)).ok())
            .fold(0, |all, file| all.saturating_add(file.len()))
    }
}
