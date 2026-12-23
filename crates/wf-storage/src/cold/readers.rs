//! Bounded CLOCK cache of open read-only cold file handles (ADR-016).
//!
//! Caps node-wide cached reader descriptors at [`MAX_OPEN_READERS`] so
//! sustained multi-GB workloads stay well below default `RLIMIT_NOFILE` limits
//! (256 on macOS, 1024 on Linux). Running a CLOCK sweep that evicts a small
//! batch of unreferenced entries keeps hot descriptors resident while
//! signaling shard-local [`super::ColdReader`] caches to drop evicted handles
//! promptly.

use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError};

use super::ColdStore;

/// Maximum simultaneously cached read-only cold file descriptors node-wide.
pub(super) const MAX_OPEN_READERS: usize = 64;
/// Number of cold descriptors evicted per CLOCK sweep when
/// [`MAX_OPEN_READERS`] is reached.
const EVICT_CHUNK: usize = 4;

struct CachedReader {
    file: Arc<File>,
    referenced: AtomicBool,
}

#[derive(Default)]
pub(super) struct ReaderCache {
    files: HashMap<u64, CachedReader>,
    order: VecDeque<u64>,
}

impl ReaderCache {
    pub(super) fn get(&self, file: u64) -> Option<Arc<File>> {
        let entry = self.files.get(&file)?;
        entry.referenced.store(true, Ordering::Relaxed);
        Some(Arc::clone(&entry.file))
    }

    /// Inserts `reader` for `file`, running a CLOCK sweep to evict up to
    /// [`EVICT_CHUNK`] cold entries when at capacity. Returns `true` if any
    /// entries were evicted (callers should bump `delete_epoch` so shard-local
    /// caches drop them).
    pub(super) fn insert(&mut self, file: u64, reader: Arc<File>) -> bool {
        if self.files.contains_key(&file) {
            return false;
        }
        let evicted = self.files.len() >= MAX_OPEN_READERS && self.evict_clock();
        self.files.insert(
            file,
            CachedReader {
                file: reader,
                referenced: AtomicBool::new(false),
            },
        );
        self.order.push_back(file);
        evicted
    }

    fn evict_clock(&mut self) -> bool {
        let mut dropped = 0_usize;
        while dropped < EVICT_CHUNK {
            let Some(id) = self.order.pop_front() else {
                break;
            };
            let Some(entry) = self.files.get_mut(&id) else {
                continue;
            };
            if std::mem::replace(entry.referenced.get_mut(), false) {
                self.order.push_back(id);
                continue;
            }
            drop(self.files.remove(&id));
            dropped = dropped.saturating_add(1);
        }
        dropped > 0
    }

    pub(super) fn remove_many(&mut self, files: &[u64]) {
        for &file in files {
            drop(self.files.remove(&file));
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
        let before_epoch = self.delete_epoch();
        {
            let guard = self.readers.read().unwrap_or_else(PoisonError::into_inner);
            if let Some(reader) = guard.get(file) {
                return Ok((reader, self.delete_epoch()));
            }
        }
        let reader = Arc::new(File::open(self.path(file))?);
        let mut guard = self.readers.write().unwrap_or_else(PoisonError::into_inner);
        let current_epoch = self.delete_epoch();
        if current_epoch != before_epoch {
            return Ok((reader, before_epoch));
        }
        if let Some(existing) = guard.get(file) {
            return Ok((existing, current_epoch));
        }
        let evicted = guard.insert(file, Arc::clone(&reader));
        let epoch = if evicted {
            self.delete_epoch
                .fetch_add(1, Ordering::Release)
                .wrapping_add(1)
        } else {
            current_epoch
        };
        Ok((reader, epoch))
    }
}

#[cfg(test)]
mod tests {
    use std::fs::{self, File};
    use std::sync::atomic::AtomicU64;

    use super::*;

    static NEXT: AtomicU64 = AtomicU64::new(0);

    fn dummy_file() -> io::Result<(PathBuf, Arc<File>)> {
        let path = std::env::temp_dir().join(format!(
            "wf-reader-clock-{}-{}.tmp",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::write(&path, b"x")?;
        let file = Arc::new(File::open(&path)?);
        Ok((path, file))
    }

    #[test]
    fn clock_eviction_preserves_referenced_entries_and_evicts_four_cold() -> io::Result<()> {
        let (path, handle) = dummy_file()?;
        let mut cache = ReaderCache::default();
        for id in 0..u64::try_from(MAX_OPEN_READERS).unwrap_or(64) {
            assert!(!cache.insert(id, Arc::clone(&handle)));
        }
        // Mark the oldest 4 entries hot.
        for id in 0_u64..4 {
            assert!(cache.get(id).is_some());
        }
        // Inserting entry 64 triggers CLOCK eviction of 4 cold entries (4..8).
        assert!(cache.insert(64, Arc::clone(&handle)));
        assert_eq!(cache.len(), MAX_OPEN_READERS - EVICT_CHUNK + 1);
        for hot in 0_u64..4 {
            assert!(cache.get(hot).is_some(), "hot entry {hot} must survive");
        }
        for cold in 4_u64..8 {
            assert!(cache.get(cold).is_none(), "cold entry {cold} must evict");
        }
        assert!(cache.get(8).is_some());
        assert!(cache.get(64).is_some());

        // Refill to capacity, reference EVERY entry, and verify CLOCK sweeps
        // once to clear reference bits then evicts EVICT_CHUNK entries.
        for id in 65_u64..68 {
            assert!(!cache.insert(id, Arc::clone(&handle)));
        }
        assert_eq!(cache.len(), MAX_OPEN_READERS);
        for id in 0_u64..68 {
            drop(cache.get(id));
        }
        assert!(cache.insert(68, Arc::clone(&handle)));
        assert_eq!(cache.len(), MAX_OPEN_READERS - EVICT_CHUNK + 1);

        drop(fs::remove_file(path));
        Ok(())
    }
}
