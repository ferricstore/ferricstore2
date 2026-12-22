//! Bounded FIFO cache of open read-only cold file handles (ADR-016).
//!
//! Caps node-wide cached reader descriptors at [`MAX_OPEN_READERS`] so
//! sustained multi-GB workloads stay well below default `RLIMIT_NOFILE` limits
//! (256 on macOS, 1024 on Linux). Evicting in small chunks rather than wiping
//! the whole table avoids open-syscall storms while signaling shard-local
//! [`super::ColdReader`] caches to drop evicted handles promptly.

use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};

use super::ColdStore;

/// Maximum simultaneously cached read-only cold file descriptors node-wide.
pub(super) const MAX_OPEN_READERS: usize = 64;
/// Number of oldest descriptors evicted together when [`MAX_OPEN_READERS`] is reached.
const EVICT_CHUNK: usize = 16;

#[derive(Default)]
pub(super) struct ReaderCache {
    files: HashMap<u64, Arc<File>>,
    order: VecDeque<u64>,
}

impl ReaderCache {
    pub(super) fn get(&self, file: u64) -> Option<Arc<File>> {
        self.files.get(&file).map(Arc::clone)
    }

    /// Inserts `reader` for `file`, evicting up to [`EVICT_CHUNK`] oldest
    /// entries when at capacity. Returns `true` if any entries were evicted
    /// (callers should bump `delete_epoch` so shard-local caches drop them).
    pub(super) fn insert(&mut self, file: u64, reader: Arc<File>) -> bool {
        if self.files.contains_key(&file) {
            return false;
        }
        let evicted = self.files.len() >= MAX_OPEN_READERS && self.evict_chunk();
        self.files.insert(file, reader);
        self.order.push_back(file);
        evicted
    }

    fn evict_chunk(&mut self) -> bool {
        let mut dropped = 0_usize;
        while dropped < EVICT_CHUNK {
            let Some(old) = self.order.pop_front() else {
                break;
            };
            if self.files.remove(&old).is_some() {
                dropped = dropped.saturating_add(1);
            }
        }
        dropped > 0
    }

    pub(super) fn remove_many(&mut self, files: &[u64]) {
        for &file in files {
            let _ = self.files.remove(&file);
        }
        if self.order.len() > MAX_OPEN_READERS.saturating_mul(2) {
            let live = &self.files;
            self.order.retain(|id| live.contains_key(id));
        }
    }

    pub(super) fn len(&self) -> usize {
        self.files.len()
    }
}

impl ColdStore {
    /// The files present, for a backup to hold (ADR-049).
    ///
    /// # Errors
    /// The directory cannot be listed.
    pub fn paths(&self) -> io::Result<Vec<PathBuf>> {
        Ok(self
            .files()?
            .into_iter()
            .map(|file| self.path(file))
            .collect())
    }

    /// Number of currently cached open read-only cold file handles.
    #[must_use]
    pub fn open_reader_count(&self) -> usize {
        self.readers
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    pub(super) fn reader(&self, file: u64) -> io::Result<Arc<File>> {
        Ok(self.reader_at_epoch(file)?.0)
    }

    pub(super) fn reader_at_epoch(&self, file: u64) -> io::Result<(Arc<File>, u64)> {
        {
            let guard = self.readers.read().unwrap_or_else(PoisonError::into_inner);
            if let Some(reader) = guard.get(file) {
                return Ok((reader, self.delete_epoch()));
            }
        }
        let reader = Arc::new(File::open(self.path(file))?);
        let mut guard = self.readers.write().unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = guard.get(file) {
            return Ok((existing, self.delete_epoch()));
        }
        let evicted = guard.insert(file, Arc::clone(&reader));
        if evicted {
            self.delete_epoch.fetch_add(1, Ordering::Release);
        }
        Ok((reader, self.delete_epoch()))
    }
}
