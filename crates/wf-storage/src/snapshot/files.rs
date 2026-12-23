//! Snapshot files of the queue node (ADR-013).
//!
//! Each snapshot is one file named by its id. Writing goes to a temp file,
//! syncs it, renames it into place and syncs the directory, so a crash leaves
//! either the whole snapshot or none. A file is the magic bytes, the id, the
//! body length, the body and a SHA-256 over everything before it. Reading
//! refuses a file whose checksum, length or id does not hold; the caller
//! decides whether an older snapshot may be used instead. Opening creates
//! missing directories and removes leftover temp files; asking for the
//! newest snapshot syncs the directory first, so what an open deletes on its
//! word is deleted on the word of a snapshot known durable.

use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

pub mod group;
pub mod stubs;

#[cfg(test)]
mod fault;
#[cfg(test)]
mod tests;

const MAGIC: &[u8; 8] = b"WFSNAP01";
const SUFFIX: &str = ".snapshot";
const TEMP_SUFFIX: &str = ".snapshot.tmp";
const DIGITS: usize = 20;
const HEADER_BYTES: usize = 24;
const DIGEST_BYTES: usize = 32;
const HEADER_BYTES_U64: u64 = 24;
const DIGEST_BYTES_U64: u64 = 32;

/// A refused snapshot read, write or removal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotError {
    /// The directory or a file could not be listed, read, written or removed.
    Unavailable,
    /// The snapshot with this id is damaged or names another id.
    Corrupt {
        /// The snapshot's id, from its file name.
        id: u64,
    },
    /// The snapshot is in place, but the directory could not be synced after
    /// the rename: after a crash it or the one before is the newest.
    Unsynced,
}

impl std::fmt::Display for SnapshotError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unavailable => formatter.write_str("snapshot storage unavailable"),
            Self::Corrupt { id } => write!(formatter, "snapshot {id} is corrupt"),
            Self::Unsynced => formatter.write_str("snapshot in place, its directory not synced"),
        }
    }
}

impl std::error::Error for SnapshotError {}

/// The snapshot directory.
#[derive(Clone, Debug)]
pub struct SnapshotFiles {
    directory: PathBuf,
}

fn unavailable(_: std::io::Error) -> SnapshotError {
    SnapshotError::Unavailable
}

/// Names `path` in an error about it, so a store that does not open says
/// where and why.
fn at(path: &Path) -> impl FnOnce(std::io::Error) -> std::io::Error + '_ {
    move |error| std::io::Error::new(error.kind(), format!("{}: {error}", path.display()))
}

fn sync_directory(directory: &Path) -> std::io::Result<()> {
    #[cfg(test)]
    if fault::take(directory) {
        return Err(std::io::Error::other("injected directory sync failure"));
    }
    File::open(directory)
        .and_then(|handle| handle.sync_all())
        .map_err(at(directory))
}

fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

/// Creates `directory` and any missing parents, syncing each parent after
/// its new entry.
fn create_durably(directory: &Path) -> std::io::Result<()> {
    match fs::create_dir(directory) {
        Ok(()) => sync_directory(parent(directory)),
        Err(error) if error.kind() == ErrorKind::AlreadyExists && directory.is_dir() => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound && parent(directory) != directory => {
            create_durably(parent(directory))?;
            create_durably(directory)
        }
        Err(error) => Err(at(directory)(error)),
    }
}

fn number(name: &str, suffix: &str) -> Option<u64> {
    let digits = name.strip_suffix(suffix)?;
    let all_digits = digits.len() == DIGITS && digits.bytes().all(|byte| byte.is_ascii_digit());
    all_digits.then(|| digits.parse().ok()).flatten()
}

impl SnapshotFiles {
    /// Uses `directory`, creating it and missing parents, and removes
    /// leftover temp files.
    ///
    /// # Errors
    /// [`SnapshotError::Unavailable`] when the directory cannot be created,
    /// listed or cleaned.
    pub fn open(directory: &Path) -> Result<Self, SnapshotError> {
        create_durably(directory).map_err(unavailable)?;
        let files = Self {
            directory: directory.to_path_buf(),
        };
        for entry in fs::read_dir(directory).map_err(unavailable)? {
            let name = entry.map_err(unavailable)?.file_name();
            if name
                .to_str()
                .and_then(|name| number(name, TEMP_SUFFIX))
                .is_some()
            {
                fs::remove_file(directory.join(&name)).map_err(unavailable)?;
            }
        }
        Ok(files)
    }

    fn path(&self, id: u64, suffix: &str) -> PathBuf {
        self.directory.join(format!("{id:020}{suffix}"))
    }

    /// The file of snapshot `id`, for a backup to hold (ADR-049).
    #[must_use]
    pub fn file(&self, id: u64) -> PathBuf {
        self.path(id, SUFFIX)
    }

    /// Snapshot ids present, oldest first.
    ///
    /// # Errors
    /// [`SnapshotError::Unavailable`] when the directory cannot be listed.
    pub fn ids(&self) -> Result<Vec<u64>, SnapshotError> {
        let mut ids = Vec::new();
        for entry in fs::read_dir(&self.directory).map_err(unavailable)? {
            let name = entry.map_err(unavailable)?.file_name();
            if let Some(id) = name.to_str().and_then(|name| number(name, SUFFIX)) {
                ids.push(id);
            }
        }
        ids.sort_unstable();
        Ok(ids)
    }

    /// Writes snapshot `id` from `parts`, in order, as one body, and makes it
    /// durable before returning.
    ///
    /// # Errors
    /// [`SnapshotError::Unavailable`] when a write, sync or rename fails; no
    /// snapshot with `id` is then visible. [`SnapshotError::Unsynced`] when
    /// the directory could not be synced after the rename: the snapshot is
    /// in place and may or may not survive a crash.
    pub fn write(&self, id: u64, parts: &[&[u8]]) -> Result<(), SnapshotError> {
        let temp = self.path(id, TEMP_SUFFIX);
        if let Err(error) = self.place(id, &temp, parts) {
            // Every attempt has an id of its own: a temp file left here is a
            // full snapshot on disk until the next open removes it.
            drop(fs::remove_file(&temp));
            return Err(error);
        }
        sync_directory(&self.directory).map_err(|_| SnapshotError::Unsynced)
    }

    /// Writes the body to `temp`, syncs it and renames it to snapshot `id`.
    fn place(&self, id: u64, temp: &Path, parts: &[&[u8]]) -> Result<(), SnapshotError> {
        let length: usize = parts.iter().map(|part| part.len()).sum();
        let length = u64::try_from(length).map_err(|_| SnapshotError::Unavailable)?;
        let mut header = MAGIC.to_vec();
        header.extend_from_slice(&id.to_be_bytes());
        header.extend_from_slice(&length.to_be_bytes());
        let mut hasher = Sha256::new();
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(temp)
            .map_err(unavailable)?;
        for part in std::iter::once(header.as_slice()).chain(parts.iter().copied()) {
            hasher.update(part);
            file.write_all(part).map_err(unavailable)?;
        }
        file.write_all(&hasher.finalize()).map_err(unavailable)?;
        file.sync_all().map_err(unavailable)?;
        drop(file);
        fs::rename(temp, self.path(id, SUFFIX)).map_err(unavailable)
    }

    /// The newest snapshot's id and body, if any. The directory is synced
    /// first: a snapshot that was in place only in memory (its rename not
    /// synced, [`SnapshotError::Unsynced`], or a process killed before the
    /// sync) must not be the one an open deletes the older snapshot's stub
    /// files, cold files and log for.
    ///
    /// # Errors
    /// [`SnapshotError::Corrupt`] when the newest snapshot is damaged;
    /// [`SnapshotError::Unavailable`] when the directory cannot be synced or
    /// the snapshot cannot be read.
    pub fn newest(&self) -> Result<Option<(u64, Vec<u8>)>, SnapshotError> {
        sync_directory(&self.directory).map_err(unavailable)?;
        let Some(id) = self.ids()?.last().copied() else {
            return Ok(None);
        };
        let body = read_verified(&self.path(id, SUFFIX), id)?;
        Ok(Some((id, body)))
    }

    /// Removes every snapshot older than `id`, oldest first.
    ///
    /// # Errors
    /// [`SnapshotError::Unavailable`] when a removal fails; the rest stay.
    pub fn remove_before(&self, id: u64) -> Result<(), SnapshotError> {
        for older in self.ids()?.into_iter().filter(|older| *older < id) {
            fs::remove_file(self.path(older, SUFFIX)).map_err(unavailable)?;
        }
        sync_directory(&self.directory).map_err(unavailable)
    }
}

fn read_exact_or_corrupt(file: &mut File, buf: &mut [u8], id: u64) -> Result<(), SnapshotError> {
    match file.read_exact(buf) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => {
            Err(SnapshotError::Corrupt { id })
        }
        Err(_) => Err(SnapshotError::Unavailable),
    }
}

fn check_eof(file: &mut File, id: u64) -> Result<(), SnapshotError> {
    let mut extra = [0_u8; 1];
    loop {
        match file.read(&mut extra) {
            Ok(0) => return Ok(()),
            Ok(_) => return Err(SnapshotError::Corrupt { id }),
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(_) => return Err(SnapshotError::Unavailable),
        }
    }
}

fn parse_header(header: &[u8; HEADER_BYTES], id: u64, file_len: u64) -> Option<usize> {
    let (magic, rest) = header.split_first_chunk::<8>()?;
    let (named, length) = rest.split_first_chunk::<8>()?;
    let length = <[u8; 8]>::try_from(length).ok()?;
    let body_len = u64::from_be_bytes(length);
    let expected = HEADER_BYTES_U64
        .checked_add(body_len)?
        .checked_add(DIGEST_BYTES_U64)?;
    let valid = magic == MAGIC && u64::from_be_bytes(*named) == id && expected == file_len;
    valid.then(|| usize::try_from(body_len).ok()).flatten()
}

/// Reads and verifies snapshot `id` from `path` with a single allocation for
/// its body.
fn read_verified(path: &Path, id: u64) -> Result<Vec<u8>, SnapshotError> {
    let mut file = File::open(path).map_err(unavailable)?;
    let file_len = file.metadata().map_err(unavailable)?.len();
    if file_len < HEADER_BYTES_U64.saturating_add(DIGEST_BYTES_U64) {
        return Err(SnapshotError::Corrupt { id });
    }
    let mut header = [0_u8; HEADER_BYTES];
    read_exact_or_corrupt(&mut file, &mut header, id)?;
    let body_len = parse_header(&header, id, file_len).ok_or(SnapshotError::Corrupt { id })?;
    let mut body = vec![0_u8; body_len];
    if !body.is_empty() {
        read_exact_or_corrupt(&mut file, &mut body, id)?;
    }
    let mut digest = [0_u8; DIGEST_BYTES];
    read_exact_or_corrupt(&mut file, &mut digest, id)?;
    check_eof(&mut file, id)?;
    let mut hasher = Sha256::new();
    hasher.update(header);
    hasher.update(&body);
    if hasher.finalize().as_slice() != digest.as_slice() {
        return Err(SnapshotError::Corrupt { id });
    }
    Ok(body)
}
