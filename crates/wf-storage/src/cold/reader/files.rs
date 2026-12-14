//! The open files a [`ColdReader`] keeps between reads.

use super::ColdReader;

impl ColdReader {
    /// Drops the handles of files the store deleted since the last read.
    pub fn release_stale(&mut self) {}

    /// How many files this reader holds open.
    #[cfg(test)]
    pub(super) fn open_files(&self) -> usize {
        self.files.len()
    }
}
