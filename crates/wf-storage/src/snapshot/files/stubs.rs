//! Stub files of the queue node (ADR-021): each finished Flow's stub is
//! written once, by the first snapshot after the Flow became one, to the
//! file of its removal hour.
//!
//! A file is a run of chunks, each a `u32` length, the CRC32 of the chunk
//! and the chunk, big-endian; it is only appended to. A snapshot appends its
//! chunks ([`StubFiles::append`]), syncs them ([`StubFiles::sync`]) before
//! it writes its body, which names each file it uses with its length, and
//! then tells the files it was written ([`StubFiles::written`]), which
//! deletes those it no longer names. An attempt that fails before its body
//! is written is abandoned: the next appends start at the named lengths
//! again. One whose body is in place but whose directory could not be synced
//! is kept ([`StubFiles::keep`]): after a crash it or the snapshot before is
//! the newest, and each finds the files it names. Opening adopts what the
//! loaded snapshot names
//! ([`StubFiles::adopt`]): files cut back to their named lengths, the rest
//! deleted.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, Read, Take};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;

use super::{SnapshotError, create_durably, number, sync_directory, unavailable};
use crate::unsynced::Unsynced;

const SUFFIX: &str = ".stubs";
const FRAME_BYTES: usize = 8;

/// The stub files and the lengths the last written snapshot names.
#[derive(Debug)]
pub struct StubFiles {
    directory: PathBuf,
    /// Each named file's length, by removal hour.
    named: BTreeMap<u64, u64>,
    /// Lengths after the appends of an attempt not written yet.
    staged: BTreeMap<u64, u64>,
    /// Files appended to since the last sync.
    open: BTreeMap<u64, File>,
    /// Hours whose `.stubs` file was created by the current uncommitted attempt.
    new_files: Vec<u64>,
    /// Whether a file was created since the last sync.
    created: bool,
    unsynced: Unsynced,
}

impl StubFiles {
    /// Uses `directory`, creating it and missing parents. Nothing is named
    /// until [`Self::adopt`].
    ///
    /// # Errors
    /// [`SnapshotError::Unavailable`] when the directory cannot be created.
    pub fn open(directory: &std::path::Path) -> Result<Self, SnapshotError> {
        create_durably(directory).map_err(unavailable)?;
        Ok(Self {
            directory: directory.to_path_buf(),
            named: BTreeMap::new(),
            staged: BTreeMap::new(),
            open: BTreeMap::new(),
            new_files: Vec::new(),
            created: false,
            unsynced: Unsynced::default(),
        })
    }

    /// Has at most about `unsynced` of the files together wait for the disk.
    #[must_use]
    pub const fn with_unsynced(mut self, unsynced: Unsynced) -> Self {
        self.unsynced = unsynced;
        self
    }

    fn path(&self, hour: u64) -> PathBuf {
        self.directory.join(format!("{hour:020}{SUFFIX}"))
    }

    /// The file of `hour`, for a backup to hold (ADR-049).
    #[must_use]
    pub fn file(&self, hour: u64) -> PathBuf {
        self.path(hour)
    }

    fn hours(&self) -> Result<Vec<u64>, SnapshotError> {
        let mut hours = Vec::new();
        for entry in fs::read_dir(&self.directory).map_err(unavailable)? {
            let name = entry.map_err(unavailable)?.file_name();
            if let Some(hour) = name.to_str().and_then(|name| number(name, SUFFIX)) {
                hours.push(hour);
            }
        }
        Ok(hours)
    }

    /// Names the files the loaded snapshot names, `(hour, length)`: each is
    /// cut back to its length, and every other stub file is deleted.
    ///
    /// # Errors
    /// [`SnapshotError::Unavailable`] when a file cannot be listed, cut or
    /// deleted.
    pub fn adopt(&mut self, named: &[(u64, u64)]) -> Result<(), SnapshotError> {
        self.named = named.iter().copied().collect();
        self.staged.clear();
        self.open.clear();
        self.new_files.clear();
        for hour in self.hours()? {
            let path = self.path(hour);
            match self.named.get(&hour) {
                Some(&length) => cut(&path, length)?,
                None => fs::remove_file(&path).map_err(unavailable)?,
            }
        }
        sync_directory(&self.directory).map_err(unavailable)
    }

    /// Hands `each` the chunks of the file of `hour` up to `length`, one in
    /// memory at a time; whether they were all there: false once the file is
    /// shorter or a chunk is damaged.
    ///
    /// # Errors
    /// [`SnapshotError::Unavailable`] when the file cannot be read, and the
    /// first error of `each`.
    pub fn read<E: From<SnapshotError>>(
        &self,
        hour: u64,
        length: u64,
        mut each: impl FnMut(&[u8]) -> Result<(), E>,
    ) -> Result<bool, E> {
        let file = File::open(self.path(hour)).map_err(unavailable)?;
        if file.metadata().map_err(unavailable)?.len() < length {
            return Ok(false);
        }
        let mut rest = BufReader::new(file).take(length);
        let mut chunk = Vec::new();
        while rest.limit() > 0 {
            if !frame(&mut rest, &mut chunk).map_err(unavailable)? {
                return Ok(false);
            }
            each(&chunk)?;
        }
        Ok(true)
    }

    /// Appends `chunk` to the file of `hour`, after what the last written
    /// snapshot names of it and this attempt's earlier appends; durable
    /// after [`Self::sync`].
    ///
    /// # Errors
    /// [`SnapshotError::Unavailable`] when the file cannot be opened, cut
    /// or written.
    pub fn append(&mut self, hour: u64, chunk: &[u8]) -> Result<(), SnapshotError> {
        let length = u32::try_from(chunk.len()).map_err(|_| SnapshotError::Unavailable)?;
        let fresh = !self.named.contains_key(&hour) && !self.staged.contains_key(&hour);
        let start = match self.staged.get(&hour) {
            Some(&staged) => staged,
            None => self.named.get(&hour).copied().unwrap_or(0),
        };
        if !self.open.contains_key(&hour) {
            let file = self.open_for_append(hour, start, fresh)?;
            self.open.insert(hour, file);
        }
        let file = self.open.get(&hour).ok_or(SnapshotError::Unavailable)?;
        let mut framed = Vec::with_capacity(chunk.len().saturating_add(FRAME_BYTES));
        framed.extend_from_slice(&length.to_be_bytes());
        framed.extend_from_slice(&crc32fast::hash(chunk).to_be_bytes());
        framed.extend_from_slice(chunk);
        file.write_all_at(&framed, start).map_err(unavailable)?;
        let end = u64::try_from(framed.len())
            .ok()
            .and_then(|added| start.checked_add(added))
            .ok_or(SnapshotError::Unavailable)?;
        self.staged.insert(hour, end);
        if self.unsynced.due(framed.len()) {
            self.sync_open()?;
        }
        Ok(())
    }

    fn sync_open(&self) -> Result<(), SnapshotError> {
        let mut open = self.open.values();
        open.try_for_each(|file| file.sync_data().map_err(unavailable))
    }

    fn open_for_append(
        &mut self,
        hour: u64,
        start: u64,
        fresh: bool,
    ) -> Result<File, SnapshotError> {
        let path = self.path(hour);
        if fresh {
            // Unlink any unreferenced leftover file so a hard-linked inode held
            // by a backup base is never truncated in place.
            if let Err(error) = fs::remove_file(&path)
                && error.kind() != std::io::ErrorKind::NotFound
            {
                return Err(unavailable(error));
            }
            let file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
                .map_err(unavailable)?;
            self.created = true;
            if !self.new_files.contains(&hour) {
                self.new_files.push(hour);
            }
            return Ok(file);
        }
        let existed = path.exists();
        self.created |= !existed;
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(unavailable)?;
        // What an abandoned attempt appended goes.
        file.set_len(start).map_err(unavailable)?;
        Ok(file)
    }

    /// Makes this attempt's appends durable.
    ///
    /// # Errors
    /// [`SnapshotError::Unavailable`] when a sync fails.
    pub fn sync(&mut self) -> Result<(), SnapshotError> {
        self.sync_open()?;
        self.open.clear();
        if self.created {
            sync_directory(&self.directory).map_err(unavailable)?;
            // Only once it held: a failed sync is tried again by the next.
            self.created = false;
        }
        Ok(())
    }

    /// Every file's length with this attempt's appends, by removal hour.
    #[must_use]
    pub fn lengths(&self) -> BTreeMap<u64, u64> {
        let mut lengths = self.named.clone();
        lengths.extend(self.staged.iter().map(|(hour, length)| (*hour, *length)));
        lengths
    }

    /// Records that the snapshot naming `named`, `(hour, length)`, is
    /// written, and deletes the files it does not name.
    ///
    /// # Errors
    /// [`SnapshotError::Unavailable`] when any unnamed file cannot be deleted
    /// (all remaining unnamed files are still attempted); any file left behind
    /// is unlinked when the directory is adopted at the next open, or before a
    /// fresh file is created when its hour is appended to again.
    pub fn written(&mut self, named: &[(u64, u64)]) -> Result<(), SnapshotError> {
        let unnamed: Vec<u64> = self
            .lengths()
            .into_keys()
            .filter(|hour| !named.iter().any(|(kept, _)| kept == hour))
            .collect();
        self.named = named.iter().copied().collect();
        self.staged.clear();
        self.open.clear();
        self.new_files.clear();
        let mut outcome = Ok(());
        for hour in unnamed {
            if let Err(error) = fs::remove_file(self.path(hour))
                && error.kind() != std::io::ErrorKind::NotFound
                && outcome.is_ok()
            {
                outcome = Err(SnapshotError::Unavailable);
            }
        }
        outcome
    }

    /// Drops an attempt that failed before its body was written: the next
    /// appends start at the named lengths again, and newly created `.stubs`
    /// files not named by any written snapshot are removed.
    pub fn abandon(&mut self) {
        self.staged.clear();
        self.open.clear();
        let created = std::mem::take(&mut self.new_files);
        for hour in created {
            if !self.named.contains_key(&hour) {
                drop(fs::remove_file(self.path(hour)));
            }
        }
    }

    /// Keeps an attempt whose body is in place but whose directory could not
    /// be synced: after a crash it or the snapshot before is the newest, so
    /// no file is deleted and none is cut below what this attempt names; the
    /// next appends start after it.
    pub fn keep(&mut self) {
        self.named = self.lengths();
        self.staged.clear();
        self.open.clear();
        self.new_files.clear();
    }
}

/// Cuts the file at `path` back to `length` when it is longer.
fn cut(path: &std::path::Path, length: u64) -> Result<(), SnapshotError> {
    let file = OpenOptions::new()
        .write(true)
        .open(path)
        .map_err(unavailable)?;
    if file.metadata().map_err(unavailable)?.len() > length {
        file.set_len(length).map_err(unavailable)?;
        file.sync_all().map_err(unavailable)?;
    }
    Ok(())
}

/// Reads the next chunk of `rest` into `chunk`; false when its frame is cut
/// or its checksum does not hold.
fn frame(rest: &mut Take<impl Read>, chunk: &mut Vec<u8>) -> std::io::Result<bool> {
    let (mut length, mut checksum) = ([0; 4], [0; 4]);
    if rest.limit() < 8 {
        return Ok(false);
    }
    rest.read_exact(&mut length)?;
    rest.read_exact(&mut checksum)?;
    let length = u32::from_be_bytes(length);
    if rest.limit() < u64::from(length) {
        return Ok(false);
    }
    chunk.clear();
    rest.by_ref().take(u64::from(length)).read_to_end(chunk)?;
    Ok(crc32fast::hash(chunk) == u32::from_be_bytes(checksum))
}
