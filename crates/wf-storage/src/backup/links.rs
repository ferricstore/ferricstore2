//! Hard links that keep a base's files while they are copied, whatever the
//! node deletes meanwhile. A link shares its file's bytes, which only grow,
//! so a base takes the length it named.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use super::{BackupError, at, create_directory, sync_directory};

const NAME: &str = "backup";

/// A file held for a base.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldFile {
    /// Its path in the data directory.
    pub path: String,
    /// How many bytes of it the base needs.
    pub length: u64,
    /// When it was last written, in nanoseconds since 1970.
    pub modified: u64,
    /// The link to read it by.
    pub held: PathBuf,
}

/// The links of one base, in `backup/` in the data directory; dropping them
/// removes them.
#[derive(Debug)]
pub struct Links {
    data: PathBuf,
    directory: PathBuf,
    files: Vec<HeldFile>,
}

fn remove_dir(directory: &Path) -> Result<bool, BackupError> {
    match fs::remove_dir_all(directory) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(at(directory)(error)),
    }
}

impl Links {
    /// Removes `<data_dir>/backup` if it exists and syncs `data_dir`.
    ///
    /// # Errors
    /// [`BackupError::Io`] when the directory cannot be removed or `data_dir`
    /// cannot be synced.
    pub fn clear(data_dir: &Path) -> Result<(), BackupError> {
        if remove_dir(&data_dir.join(NAME))? {
            sync_directory(data_dir)?;
        }
        Ok(())
    }

    /// No links yet for the data directory `data`; those a stopped node left
    /// are removed.
    ///
    /// # Errors
    /// [`BackupError::Io`] when the links' directory cannot be made anew.
    pub fn open(data: &Path) -> Result<Self, BackupError> {
        let directory = data.join(NAME);
        let _removed = remove_dir(&directory)?;
        create_directory(&directory)?;
        Ok(Self {
            data: data.to_path_buf(),
            directory,
            files: Vec::new(),
        })
    }

    /// Holds the first `length` bytes of the file at `path`, or all it has
    /// now.
    ///
    /// # Errors
    /// [`BackupError::Io`] when it cannot be linked, and
    /// [`BackupError::Damaged`] when it is outside the data directory or
    /// shorter than `length`.
    pub fn hold(&mut self, path: &Path, length: Option<u64>) -> Result<(), BackupError> {
        let name = path
            .strip_prefix(&self.data)
            .ok()
            .and_then(Path::to_str)
            .ok_or_else(|| super::damaged(path, "not a file of the data directory"))?;
        let held = self.directory.join(self.files.len().to_string());
        fs::hard_link(path, &held).map_err(at(path))?;
        let metadata = fs::metadata(&held).map_err(at(&held))?;
        let length = length.unwrap_or(metadata.len());
        if metadata.len() < length {
            return Err(super::damaged(path, "shorter than its snapshot names"));
        }
        let modified = metadata
            .modified()
            .map_err(at(&held))?
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| u64::try_from(since.as_nanos()).unwrap_or(0));
        self.files.push(HeldFile {
            path: name.to_owned(),
            length,
            modified,
            held,
        });
        Ok(())
    }

    /// The files held, in the order they were asked for.
    #[must_use]
    pub fn files(&self) -> &[HeldFile] {
        &self.files
    }
}

impl Drop for Links {
    fn drop(&mut self) {
        // What stays goes when the next links are made.
        drop(remove_dir(&self.directory));
    }
}
