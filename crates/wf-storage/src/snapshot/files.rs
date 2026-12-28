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
//!
//! A body is never in memory whole (ADR-054): it is [gathered](Gathered) in
//! blocks, some of them on disk, [written](Writing) and [read](Body) in
//! pieces.

use std::fs::{self, File};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use crate::unsynced::Unsynced;

mod body;
mod gathered;
pub mod group;
pub mod stubs;
mod writing;

pub use body::Body;
pub use gathered::Gathered;
pub use writing::Writing;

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
/// What is read of a body at once.
const PIECE: usize = 1024 * 1024;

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
    unsynced: Unsynced,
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
            unsynced: Unsynced::default(),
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

    /// Has at most about `unsynced` of each file written wait for the disk.
    #[must_use]
    pub const fn with_unsynced(mut self, unsynced: Unsynced) -> Self {
        self.unsynced = unsynced;
        self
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

    /// The newest snapshot's id and body, if any, its checksum verified before
    /// any of it is handed over. The directory is synced first: a snapshot that was in place only in memory (its rename not
    /// synced, [`SnapshotError::Unsynced`], or a process killed before the
    /// sync) must not be the one an open deletes the older snapshot's stub
    /// files, cold files and log for.
    ///
    /// # Errors
    /// [`SnapshotError::Corrupt`] when the newest snapshot is damaged;
    /// [`SnapshotError::Unavailable`] when the directory cannot be synced or
    /// the snapshot cannot be read.
    pub fn newest(&self) -> Result<Option<(u64, Body)>, SnapshotError> {
        sync_directory(&self.directory).map_err(unavailable)?;
        let Some(id) = self.ids()?.last().copied() else {
            return Ok(None);
        };
        let body = Body::verified(&self.path(id, SUFFIX), id)?;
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
