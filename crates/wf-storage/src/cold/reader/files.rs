//! The open files a [`ColdReader`] keeps between reads.

use std::fs::File;
use std::io;
use std::sync::Arc;

use super::ColdReader;

/// Files a reader keeps open at most; a read past it evicts one oldest handle.
const OPEN_FILES_MAX: usize = 32;

impl ColdReader {
    fn clear_files(&mut self) {
        self.files.clear();
        self.file_order.clear();
    }

    /// Drops the handles of files the store deleted since the last read.
    ///
    /// A handle keeps the blocks of a deleted file on disk until it is dropped
    /// (on Linux a deleted file is freed with its last descriptor), and a
    /// reader only looked for deleted files when it next read: an idle shard
    /// pinned them for as long as it stayed idle. One atomic load when nothing
    /// was deleted, so an idle tick may call it every time.
    pub fn release_stale(&mut self) {
        let current = self.store.delete_epoch();
        if current != self.epoch {
            self.clear_files();
            self.epoch = current;
        }
    }

    /// The handle of `file`, opened the first time it is read.
    pub(super) fn file(&mut self, file: u64) -> io::Result<Arc<File>> {
        self.release_stale();
        if let Some(handle) = self.files.get(&file) {
            return Ok(Arc::clone(handle));
        }
        let (handle, epoch) = self.store.reader_at_epoch(file)?;
        if epoch != self.epoch {
            self.clear_files();
            self.epoch = epoch;
        }
        let latest = self.store.delete_epoch();
        if latest != self.epoch {
            self.clear_files();
            self.epoch = latest;
            return Ok(handle);
        }
        while self.files.len() >= OPEN_FILES_MAX {
            let Some(victim) = self.file_order.pop_front() else {
                self.files.clear();
                break;
            };
            drop(self.files.remove(&victim));
        }
        self.files.insert(file, Arc::clone(&handle));
        self.file_order.push_back(file);
        Ok(handle)
    }

    /// How many files this reader holds open.
    #[must_use]
    pub fn open_files(&self) -> usize {
        self.files.len()
    }
}
