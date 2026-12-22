//! The reader's side of a backup: which moments it holds, and a data
//! directory as it was at one of them.

use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use crate::log::{GroupLogLimits, whole_blocks};

use super::directory::{LINES, SEGMENT, bases, lines, numbered};
use super::synced::Synced;
use super::{
    BackupError, Base, at, create_directory, damaged, numbers, private, read_pieces, sync_directory,
};

/// The file a data directory holds while it is being restored: a node does
/// not open one that has it.
pub const RESTORING: &str = "restoring";

/// The backups in one directory, one for each data directory's id.
#[derive(Debug)]
pub struct Backups {
    root: PathBuf,
    ids: Vec<String>,
}

/// One data directory's backup.
#[derive(Debug)]
pub struct Backup {
    directory: PathBuf,
    bases: Vec<Base>,
    /// Each segment's lines.
    log: BTreeMap<u64, Vec<Synced>>,
}

/// A moment to restore: a base and how much of the log after it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Moment {
    /// When it was, in milliseconds since 1970, by the node's clock.
    pub time: u64,
    /// The base it starts from.
    pub base: Base,
    /// The last segment and its length then.
    pub until: (u64, u64),
}

impl Backups {
    /// The backups in `root`.
    ///
    /// # Errors
    /// [`BackupError::Io`] when it cannot be listed.
    pub fn open(root: &Path) -> Result<Self, BackupError> {
        let mut ids = Vec::new();
        for entry in fs::read_dir(root).map_err(at(root))? {
            let entry = entry.map_err(at(root))?;
            if entry.path().join("bases").is_dir()
                && let Some(id) = entry.file_name().to_str()
            {
                ids.push(id.to_owned());
            }
        }
        ids.sort_unstable();
        Ok(Self {
            root: root.to_path_buf(),
            ids,
        })
    }

    /// The ids of the data directories backed up here.
    #[must_use]
    pub fn ids(&self) -> &[String] {
        &self.ids
    }

    /// The backup of data directory `id`, or, without one, the only backup
    /// there is.
    ///
    /// # Errors
    /// [`BackupError::Refused`] when there is none, or several and none was
    /// named; and as [`Backup::bases`] is read.
    pub fn only(&self, id: Option<&str>) -> Result<Backup, BackupError> {
        let found = match (id, self.ids.as_slice()) {
            (Some(id), ids) => ids.iter().find(|held| *held == id),
            (None, [only]) => Some(only),
            (None, []) => None,
            (None, several) => {
                return Err(BackupError::Refused(format!(
                    "{} data directories are backed up here; name one of {}",
                    several.len(),
                    several.join(", ")
                )));
            }
        };
        let id = found.ok_or_else(|| {
            BackupError::Refused(format!("{} holds no such backup", self.root.display()))
        })?;
        Backup::open(self.root.join(id))
    }
}

impl Backup {
    fn open(directory: PathBuf) -> Result<Self, BackupError> {
        let bases = bases(&directory)?;
        let mut log = BTreeMap::new();
        for segment in numbers(&directory.join("log"), LINES)? {
            log.insert(segment, lines(&directory, segment)?.0);
        }
        Ok(Self {
            directory,
            bases,
            log,
        })
    }

    /// Its bases, oldest first.
    #[must_use]
    pub fn bases(&self) -> &[Base] {
        &self.bases
    }

    /// Where the log copied after `base` was whole, in the order it was
    /// copied, each with its segment.
    fn lines<'a>(&'a self, base: &'a Base) -> impl Iterator<Item = (u64, &'a Synced)> + 'a {
        let mut next = Some(base.segment);
        std::iter::from_fn(move || {
            let segment = next?;
            let lines = self.log.get(&segment)?;
            // Only a segment copied whole is followed by the next.
            next = lines
                .last()
                .filter(|last| last.closed)
                .and_then(|_| segment.checked_add(1));
            Some(lines.iter().map(move |line| (segment, line)))
        })
        .flatten()
        .filter(|(segment, line)| (*segment, line.length) >= base.ready)
    }

    /// The moments that start from `base`: where a copy ended. One goes on
    /// after a segment it closes, so the node held more by then.
    fn moments<'a>(&'a self, base: &'a Base) -> impl Iterator<Item = Moment> + 'a {
        self.lines(base)
            .filter(|(_, line)| !line.closed)
            .map(|(segment, line)| Moment {
                time: line.time,
                base: base.clone(),
                until: (segment, line.length),
            })
    }

    /// All there is after `base`, a last copy that did not end included: the
    /// node as it was some time after the last moment.
    fn newest(&self, base: &Base) -> Option<Moment> {
        let (segment, line) = self.lines(base).last()?;
        Some(Moment {
            time: self
                .moments(base)
                .last()
                .map_or(line.time, |last| last.time),
            base: base.clone(),
            until: (segment, line.length),
        })
    }

    /// The first and last moment that start from `base`.
    #[must_use]
    pub fn range(&self, base: &Base) -> Option<(u64, u64)> {
        let mut moments = self.moments(base).map(|moment| moment.time);
        let first = moments.next()?;
        Some((first, moments.last().unwrap_or(first)))
    }

    /// The last moment not after `time` (ms), or without one all there is,
    /// which may hold changes made after the moment it names.
    ///
    /// # Errors
    /// [`BackupError::Before`] when every moment is after `time`, and
    /// [`BackupError::Refused`] when there is none at all.
    pub fn moment(&self, time: Option<u64>) -> Result<Moment, BackupError> {
        let found = self.bases.iter().rev().find_map(|base| match time {
            Some(time) => self
                .moments(base)
                .filter(|moment| moment.time <= time)
                .last(),
            None => self.newest(base),
        });
        if let Some(moment) = found {
            return Ok(moment);
        }
        let first = self
            .bases
            .iter()
            .find_map(|base| self.range(base).map(|(first, _)| first));
        Err(first.map_or_else(
            || BackupError::Refused("the backup holds no whole base yet".to_owned()),
            |first| BackupError::Before { first },
        ))
    }

    /// Writes the data directory as it was at `moment` to `target`, which is
    /// not there or empty, checking everything it copies. Until it is whole
    /// it holds [`RESTORING`].
    ///
    /// # Errors
    /// [`BackupError::Refused`] for a directory in use,
    /// [`BackupError::Damaged`] for a file or segment that is not what was
    /// written, and [`BackupError::Io`].
    pub fn restore(
        &self,
        moment: &Moment,
        target: &Path,
        limits: GroupLogLimits,
    ) -> Result<(), BackupError> {
        prepare(target)?;
        for file in &moment.base.files {
            let source = self.directory.join("files").join(&file.digest);
            let path = target.join(&file.path);
            if let Some(parent) = path.parent() {
                create_directory(parent)?;
            }
            let mut out = private().create_new(true).open(&path).map_err(at(&path))?;
            let digest = read_pieces(&source, file.length, |piece| {
                out.write_all(piece).map_err(at(&path))
            })?;
            if digest != file.digest {
                return Err(damaged(&source, "its bytes are not those it was named for"));
            }
            out.sync_all().map_err(at(&path))?;
        }
        self.restore_log(moment, target, limits)?;
        for part in ["snapshots", "stubs", "cold", "log"] {
            let part = target.join(part);
            create_directory(&part)?;
            sync_directory(&part)?;
        }
        sync_directory(target)?;
        let marker = target.join(RESTORING);
        fs::remove_file(&marker).map_err(at(&marker))?;
        sync_directory(target)
    }

    /// Copies the log of `moment`, its last segment cut where it was then.
    fn restore_log(
        &self,
        moment: &Moment,
        target: &Path,
        limits: GroupLogLimits,
    ) -> Result<(), BackupError> {
        let log = target.join("log");
        create_directory(&log)?;
        let (last, cut) = moment.until;
        for segment in moment.base.segment..=last {
            let source = numbered(&self.directory.join("log"), segment, SEGMENT);
            let length = if segment == last {
                cut
            } else {
                self.log
                    .get(&segment)
                    .and_then(|lines| lines.last())
                    .map_or(0, |line| line.length)
            };
            let mut bytes = Vec::new();
            let _digest = read_pieces(&source, length, |piece| {
                bytes.extend_from_slice(piece);
                Ok(())
            })?;
            // A node cuts what is not whole at its log's end without a word.
            if !whole_blocks(&bytes, limits.max_block_bytes) {
                return Err(damaged(&source, "its blocks are not whole"));
            }
            let path = numbered(&log, segment, SEGMENT);
            let mut out = private().create_new(true).open(&path).map_err(at(&path))?;
            out.write_all(&bytes)
                .and_then(|()| out.sync_all())
                .map_err(at(&path))?;
        }
        Ok(())
    }
}

/// Makes `target` and marks it as being restored.
fn prepare(target: &Path) -> Result<(), BackupError> {
    if target.exists() {
        for entry in fs::read_dir(target).map_err(at(target))? {
            let name = entry.map_err(at(target))?.file_name();
            // What a new ext4 volume holds.
            if name.to_str() != Some("lost+found") {
                return Err(BackupError::Refused(format!(
                    "{} is not empty: a restore needs a new data directory",
                    target.display()
                )));
            }
        }
    } else {
        create_directory(target)?;
    }
    let marker = target.join(RESTORING);
    let mut file = private()
        .create_new(true)
        .open(&marker)
        .map_err(at(&marker))?;
    file.write_all(
        b"A restore into this directory has not finished. Empty it and restore again.\n",
    )
    .and_then(|()| file.sync_all())
    .map_err(at(&marker))?;
    sync_directory(target)
}

/// Empties `target`, a data directory restored to be looked at, and removes
/// it where it can be: not when it is a volume of its own.
///
/// # Errors
/// [`BackupError::Io`] when something in it cannot be removed.
pub fn clear(target: &Path) -> Result<(), BackupError> {
    for entry in fs::read_dir(target).map_err(at(target))? {
        let entry = entry.map_err(at(target))?;
        if entry.file_name().to_str() == Some("lost+found") {
            continue;
        }
        let path = entry.path();
        let directory = entry.file_type().map_err(at(&path))?.is_dir();
        if directory {
            fs::remove_dir_all(&path).map_err(at(&path))?;
        } else {
            fs::remove_file(&path).map_err(at(&path))?;
        }
    }
    let _removed = fs::remove_dir(target);
    Ok(())
}
