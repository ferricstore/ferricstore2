//! The writer's side of a backup: one node, its bases and its log.

use std::collections::HashSet;
use std::fs::{self, File, TryLockError};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};

use super::log::BackupLog;
use super::synced::Synced;
use super::{
    BackupError, Base, at, create_directory, damaged, numbers, private, read_pieces, sync_directory,
};

pub(super) const BASE: &str = ".base";
const BASE_TEMP: &str = ".base.tmp";
pub(super) const SEGMENT: &str = ".wfgl";
pub(super) const LINES: &str = ".synced";
/// The copy under way in `files/`.
const COPYING: &str = "copying";

/// The backup of one data directory, held by the node that writes it.
#[derive(Debug)]
pub struct BackupDirectory {
    directory: PathBuf,
    /// The lock, for as long as this is.
    _held: File,
}

/// The file `number` with `suffix` in `directory`.
pub(super) fn numbered(directory: &Path, number: u64, suffix: &str) -> PathBuf {
    directory.join(format!("{number:020}{suffix}"))
}

pub(super) fn remove(path: &Path) -> Result<(), BackupError> {
    match fs::remove_file(path) {
        Err(error) if error.kind() != ErrorKind::NotFound => Err(at(path)(error)),
        _ => Ok(()),
    }
}

/// The file at `path` in a backup; `None` for one its node deleted since it was
/// listed, as it was needed no more.
fn listed(path: &Path) -> Result<Option<Vec<u8>>, BackupError> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(at(path)(error)),
    }
}

/// Every base in `directory`, oldest first.
pub(super) fn bases(directory: &Path) -> Result<Vec<Base>, BackupError> {
    let directory = directory.join("bases");
    let mut found = Vec::new();
    for snapshot in numbers(&directory, BASE)? {
        let path = numbered(&directory, snapshot, BASE);
        let Some(bytes) = listed(&path)? else {
            continue;
        };
        let base = std::str::from_utf8(&bytes)
            .ok()
            .and_then(Base::parse)
            .filter(|base| base.snapshot == snapshot)
            .ok_or_else(|| damaged(&path, "not a list this release reads"))?;
        found.push(base);
    }
    Ok(found)
}

/// The lines of `segment` in `directory`, and the bytes they take: none for a
/// segment without lines.
pub(super) fn lines(directory: &Path, segment: u64) -> Result<(Vec<Synced>, usize), BackupError> {
    let path = numbered(&directory.join("log"), segment, LINES);
    let bytes = listed(&path)?.unwrap_or_default();
    Synced::parse_all(&bytes).map_err(|error| damaged(&path, &error.to_string()))
}

impl BackupDirectory {
    /// Opens the backup of data directory `id` in `root`, making it when
    /// there is none. `root` itself has to be there: one that is not mounted
    /// is an error, not a new directory on the disk under it.
    ///
    /// # Errors
    /// [`BackupError::Io`] when it cannot be made or opened, and
    /// [`BackupError::Held`] while another node writes it.
    pub fn open(root: &Path, id: &str) -> Result<Self, BackupError> {
        let directory = root.join(id);
        create_directory(&directory)?;
        for part in ["bases", "files", "log"] {
            create_directory(&directory.join(part))?;
        }
        let lock = directory.join("lock");
        let held = private()
            .create(true)
            .truncate(false)
            .open(&lock)
            .map_err(at(&lock))?;
        match held.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Err(BackupError::Held),
            Err(TryLockError::Error(error)) => return Err(at(&lock)(error)),
        }
        Ok(Self {
            directory,
            _held: held,
        })
    }

    /// The log's side of the backup, written while files are stored.
    #[must_use]
    pub fn log(&self) -> BackupLog {
        BackupLog::new(&self.directory)
    }

    /// The bases whose lists are whole, oldest first.
    ///
    /// # Errors
    /// [`BackupError::Io`], and [`BackupError::Damaged`] for a list that is
    /// not what was written.
    pub fn bases(&self) -> Result<Vec<Base>, BackupError> {
        bases(&self.directory)
    }

    /// Whether the file `digest` is kept.
    #[must_use]
    pub fn stores(&self, digest: &str) -> bool {
        self.directory.join("files").join(digest).exists()
    }

    /// Keeps the first `length` bytes of the file at `source`, once however
    /// often they are given; returns their name. `between` runs after every
    /// piece of a long copy, and its error ends it.
    ///
    /// # Errors
    /// [`BackupError::Io`] when a read or write fails, and `between`'s.
    pub fn store(
        &self,
        source: &Path,
        length: u64,
        between: &mut dyn FnMut() -> Result<(), BackupError>,
    ) -> Result<String, BackupError> {
        let files = self.directory.join("files");
        let copying = files.join(COPYING);
        remove(&copying)?;
        let mut target = private()
            .create_new(true)
            .open(&copying)
            .map_err(at(&copying))?;
        let copied = read_pieces(source, length, |piece| {
            target.write_all(piece).map_err(at(&copying))?;
            between()
        })
        .and_then(|digest| {
            target.sync_all().map_err(at(&copying))?;
            Ok(digest)
        });
        let digest = match copied {
            Ok(digest) => digest,
            Err(error) => {
                // Removed before the next copy if not now.
                drop(remove(&copying));
                return Err(error);
            }
        };
        let kept = files.join(&digest);
        if kept.exists() {
            remove(&copying)?;
        } else {
            fs::rename(&copying, &kept).map_err(at(&kept))?;
        }
        Ok(digest)
    }

    /// Writes `base`'s list, whole or not at all: from then on it exists.
    /// Its files are stored and its log synced up to its `ready` before.
    ///
    /// # Errors
    /// [`BackupError::Refused`] for a file outside the data directory, and
    /// [`BackupError::Io`] when a write or sync fails.
    pub fn finish(&self, base: &Base) -> Result<(), BackupError> {
        let text = base.encode().ok_or_else(|| {
            BackupError::Refused("a base names a file outside its data directory".to_owned())
        })?;
        // The files' names first: a list never names one a crash took.
        sync_directory(&self.directory.join("files"))?;
        let bases = self.directory.join("bases");
        let temp = numbered(&bases, base.snapshot, BASE_TEMP);
        let path = numbered(&bases, base.snapshot, BASE);
        let mut file = private()
            .create(true)
            .truncate(true)
            .open(&temp)
            .map_err(at(&temp))?;
        file.write_all(text.as_bytes())
            .and_then(|()| file.sync_all())
            .map_err(at(&temp))?;
        fs::rename(&temp, &path).map_err(at(&path))?;
        sync_directory(&bases)
    }

    /// Removes the bases no moment from `from` (ms) on needs, those before
    /// the last one taken by then, and with them the log and files no base
    /// left needs. The newest base stays.
    ///
    /// # Errors
    /// [`BackupError::Io`] when a file cannot be removed; what is left goes
    /// next time.
    pub fn prune(&self, from: u64) -> Result<(), BackupError> {
        let mut kept = self.bases()?;
        let gone = kept
            .iter()
            .skip(1)
            .take_while(|next| next.taken <= from)
            .count();
        let bases = self.directory.join("bases");
        for base in kept.drain(..gone) {
            remove(&numbered(&bases, base.snapshot, BASE))?;
        }
        sync_directory(&bases)?;
        let Some(oldest) = kept.first().map(|base| base.segment) else {
            return Ok(());
        };
        let log = self.directory.join("log");
        // The lines last: a segment without its lines is not read.
        for suffix in [SEGMENT, LINES] {
            let mut segments = numbers(&log, suffix)?;
            segments.retain(|segment| *segment < oldest);
            for segment in segments {
                remove(&numbered(&log, segment, suffix))?;
            }
        }
        let named: HashSet<&str> = kept
            .iter()
            .flat_map(|base| base.files.iter().map(|file| file.digest.as_str()))
            .collect();
        let files = self.directory.join("files");
        for entry in fs::read_dir(&files).map_err(at(&files))? {
            let entry = entry.map_err(at(&files))?;
            let name = entry.file_name();
            if !name.to_str().is_some_and(|name| named.contains(name)) {
                remove(&entry.path())?;
            }
        }
        // Lists a crash left half written.
        for snapshot in numbers(&bases, BASE_TEMP)? {
            remove(&numbered(&bases, snapshot, BASE_TEMP))?;
        }
        Ok(())
    }
}
