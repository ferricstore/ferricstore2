//! Writing a snapshot's file in pieces (ADR-054).

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::PathBuf;

use sha2::{Digest, Sha256};

use super::{
    MAGIC, SUFFIX, SnapshotError, SnapshotFiles, TEMP_SUFFIX, sync_directory, unavailable,
};

/// A snapshot being written: in no listing until it is finished, and gone
/// when it is dropped before that.
#[derive(Debug)]
pub struct Writing {
    files: SnapshotFiles,
    id: u64,
    temp: PathBuf,
    file: File,
    hasher: Sha256,
    /// The bytes its body is still to get.
    left: u64,
    placed: bool,
}

impl SnapshotFiles {
    /// Begins snapshot `id`, whose body has `length` bytes.
    ///
    /// # Errors
    /// [`SnapshotError::Unavailable`] when its file cannot be written.
    pub fn begin(&self, id: u64, length: u64) -> Result<Writing, SnapshotError> {
        let temp = self.path(id, TEMP_SUFFIX);
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temp)
            .map_err(unavailable)?;
        let mut writing = Writing {
            files: self.clone(),
            id,
            temp,
            file,
            hasher: Sha256::new(),
            left: length,
            placed: false,
        };
        for part in [MAGIC, &id.to_be_bytes(), &length.to_be_bytes()] {
            writing.put(part)?;
        }
        Ok(writing)
    }
}

impl Writing {
    fn put(&mut self, bytes: &[u8]) -> Result<(), SnapshotError> {
        self.hasher.update(bytes);
        self.file.write_all(bytes).map_err(unavailable)?;
        if self.files.unsynced.due(bytes.len()) {
            self.file.sync_data().map_err(unavailable)?;
        }
        Ok(())
    }

    /// Adds the next `bytes` of the body.
    ///
    /// # Errors
    /// [`SnapshotError::Unavailable`] when they cannot be written, or are
    /// more than the body was to have.
    pub fn add(&mut self, bytes: &[u8]) -> Result<(), SnapshotError> {
        self.left = u64::try_from(bytes.len())
            .ok()
            .and_then(|length| self.left.checked_sub(length))
            .ok_or(SnapshotError::Unavailable)?;
        self.put(bytes)
    }

    /// Makes the snapshot durable and puts it in place.
    ///
    /// # Errors
    /// [`SnapshotError::Unavailable`] when its body is not whole, or a
    /// write, sync or rename fails; no snapshot with its id is then visible.
    /// [`SnapshotError::Unsynced`] when the directory could not be synced
    /// after the rename: the snapshot is in place and may or may not survive
    /// a crash.
    pub fn finish(mut self) -> Result<(), SnapshotError> {
        if self.left > 0 {
            return Err(SnapshotError::Unavailable);
        }
        let digest = std::mem::take(&mut self.hasher).finalize();
        self.file.write_all(&digest).map_err(unavailable)?;
        self.file.sync_all().map_err(unavailable)?;
        fs::rename(&self.temp, self.files.path(self.id, SUFFIX)).map_err(unavailable)?;
        self.placed = true;
        sync_directory(&self.files.directory).map_err(|_| SnapshotError::Unsynced)
    }
}

impl Drop for Writing {
    /// Every attempt has an id of its own: a temp file left here is a full
    /// snapshot on disk until the next open removes it.
    fn drop(&mut self) {
        if !self.placed {
            drop(fs::remove_file(&self.temp));
        }
    }
}
