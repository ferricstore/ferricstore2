//! The writer's side of a backup: one node, its bases and its log.

use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File, TryLockError};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};

use crate::unsynced::Unsynced;

use super::identity::valid_id;
use super::log::BackupLog;
use super::synced::Synced;
use super::{
    BackupError, Base, at, create_directory, damaged, numbers, private, read_pieces_into,
    sync_directory,
};

#[cfg(test)]
mod tests;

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
    unsynced: Unsynced,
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
    read_bases(&directory, numbers(&directory, BASE)?)
}

/// The bases with `snapshots` in `directory`, without those deleted since.
fn read_bases(directory: &Path, snapshots: Vec<u64>) -> Result<Vec<Base>, BackupError> {
    let mut found = Vec::new();
    for snapshot in snapshots {
        let path = numbered(directory, snapshot, BASE);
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
pub(super) fn lines(
    directory: &Path,
    segment: u64,
    allow_torn_tail: bool,
) -> Result<(Vec<Synced>, usize), BackupError> {
    let path = numbered(&directory.join("log"), segment, LINES);
    let bytes = listed(&path)?.unwrap_or_default();
    Synced::parse_all(&bytes, allow_torn_tail).map_err(|error| match error {
        BackupError::Damaged(what) => damaged(&path, &what),
        other => other,
    })
}

/// Every segment's lines in `directory/log`, allowing a torn tail only on the
/// highest segment.
pub(super) fn read_log(directory: &Path) -> Result<Log, BackupError> {
    let mut log = BTreeMap::new();
    let segments = numbers(&directory.join("log"), LINES)?;
    let highest = segments.last().copied();
    for segment in segments {
        let allow_torn_tail = highest == Some(segment);
        log.insert(segment, lines(directory, segment, allow_torn_tail)?.0);
    }
    Ok(log)
}

/// Every segment's lines, by segment.
type Log = BTreeMap<u64, Vec<Synced>>;

/// The bases in `directory`, oldest first, and the log that `read` finds there
/// after them. Its node may go on meanwhile, and deletes a base before it deletes
/// the log it starts from: one that is gone by the end is left out, as its log
/// may be. When all are, there are newer ones to read.
pub(super) fn held(
    directory: &Path,
    read: impl Fn(&Path) -> Result<Log, BackupError>,
) -> Result<(Vec<Base>, Log), BackupError> {
    let bases = directory.join("bases");
    loop {
        let snapshots = numbers(&bases, BASE)?;
        let none = snapshots.is_empty();
        let mut found = read_bases(&bases, snapshots)?;
        let log = read(directory)?;
        found.retain(|base| numbered(&bases, base.snapshot, BASE).exists());
        if none || !found.is_empty() {
            return Ok((found, log));
        }
    }
}

/// Whether any restorable open moment starting from `base` is at or before
/// `from`.
fn has_open_moment_at_or_before(log: &Log, base: &Base, from: u64) -> bool {
    let mut next = Some(base.segment);
    while let Some(segment) = next {
        let Some(written) = log.get(&segment) else {
            break;
        };
        if segment >= base.ready.0
            && written.iter().any(|line| {
                line.is_moment_of(base) && (segment, line.length) >= base.ready && line.time <= from
            })
        {
            return true;
        }
        next = written
            .last()
            .filter(|last| last.closed)
            .and_then(|_| segment.checked_add(1));
    }
    false
}

impl BackupDirectory {
    /// Opens the backup of data directory `id` in `root`, making it when
    /// there is none. `root` itself has to be there: one that is not mounted
    /// is an error, not a new directory on the disk under it.
    ///
    /// # Errors
    /// [`BackupError::Refused`] when `id` is not a valid backup id,
    /// [`BackupError::Io`] when it cannot be made or opened, and
    /// [`BackupError::Held`] while another node writes it.
    pub fn open(root: &Path, id: &str) -> Result<Self, BackupError> {
        if !valid_id(id) {
            return Err(BackupError::Refused(format!("invalid backup id: {id:?}")));
        }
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
            unsynced: Unsynced::default(),
            _held: held,
        })
    }

    /// Has at most about `unsynced` of each file written wait for the disk.
    #[must_use]
    pub const fn with_unsynced(mut self, unsynced: Unsynced) -> Self {
        self.unsynced = unsynced;
        self
    }

    /// The log's side of the backup, written while files are stored.
    #[must_use]
    pub fn log(&self) -> BackupLog {
        BackupLog::new(&self.directory, self.unsynced)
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
        let mut buffer = Vec::new();
        self.store_into(source, length, &mut buffer, between)
    }

    /// As [`Self::store`], reusing `buffer` across calls to avoid repeated
    /// piece buffer allocations.
    ///
    /// # Errors
    /// [`BackupError::Io`] when a read or write fails, and `between`'s.
    pub fn store_into(
        &self,
        source: &Path,
        length: u64,
        buffer: &mut Vec<u8>,
        between: &mut dyn FnMut() -> Result<(), BackupError>,
    ) -> Result<String, BackupError> {
        let files = self.directory.join("files");
        let copying = files.join(COPYING);
        remove(&copying)?;
        let mut target = private()
            .create_new(true)
            .open(&copying)
            .map_err(at(&copying))?;
        let mut unsynced = self.unsynced;
        let copied = read_pieces_into(source, length, buffer, false, |piece| {
            target.write_all(piece).map_err(at(&copying))?;
            if unsynced.due(piece.len()) {
                target.sync_data().map_err(at(&copying))?;
            }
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
        // The files' and log's names first: a list never names one a crash took.
        sync_directory(&self.directory.join("files"))?;
        sync_directory(&self.directory.join("log"))?;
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

    /// Removes files in `files/` and half-written lists in `bases/` that no
    /// whole base references.
    ///
    /// # Errors
    /// [`BackupError::Io`] or [`BackupError::Damaged`] when bases cannot be
    /// read or an unreferenced file cannot be removed.
    pub fn sweep_orphans(&self) -> Result<(), BackupError> {
        let kept = self.bases()?;
        self.sweep_orphans_for(&kept)
    }

    fn sweep_orphans_for(&self, kept: &[Base]) -> Result<(), BackupError> {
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
        let bases = self.directory.join("bases");
        // Lists a crash left half written.
        for snapshot in numbers(&bases, BASE_TEMP)? {
            remove(&numbered(&bases, snapshot, BASE_TEMP))?;
        }
        Ok(())
    }

    /// Removes the bases no moment from `from` (ms) on needs, those before
    /// the last one whose earliest restorable open moment is at or before
    /// `from`, and with them the log and files no base left needs. The newest
    /// base stays.
    ///
    /// # Errors
    /// [`BackupError::Io`] when a file cannot be removed (what is left goes
    /// next time), and [`BackupError::Damaged`] when a base list or log line
    /// is damaged.
    pub fn prune(&self, from: u64) -> Result<(), BackupError> {
        let mut kept = self.bases()?;
        let gone = if kept.len() > 1 {
            let log = read_log(&self.directory)?;
            // One in between may serve no moment: a member that skipped entries
            // right after it takes another at once (ADR-052).
            kept.iter()
                .rposition(|base| has_open_moment_at_or_before(&log, base, from))
                .unwrap_or(0)
        } else {
            0
        };
        let bases = self.directory.join("bases");
        for base in kept.drain(..gone) {
            remove(&numbered(&bases, base.snapshot, BASE))?;
        }
        if gone > 0 {
            sync_directory(&bases)?;
        }
        let Some(oldest) = kept.first().map(|base| base.segment) else {
            return Ok(());
        };
        let log = self.directory.join("log");
        // The lines first: a segment without its lines is not read, and a crash
        // never leaves lines without their segment.
        for suffix in [LINES, SEGMENT] {
            let mut segments = numbers(&log, suffix)?;
            segments.retain(|segment| *segment < oldest);
            if segments.is_empty() {
                continue;
            }
            for segment in segments {
                remove(&numbered(&log, segment, suffix))?;
            }
            sync_directory(&log)?;
        }
        self.sweep_orphans_for(&kept)
    }
}
