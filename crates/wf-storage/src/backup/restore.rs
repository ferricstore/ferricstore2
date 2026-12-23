//! The reader's side of a backup: which moments it holds, and a data
//! directory as it was at one of them.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{ErrorKind, Read};
use std::path::{Path, PathBuf};

use crate::log::GroupLogLimits;

use super::directory::{bases, read_log};
use super::synced::Synced;
use super::{BackupError, Base, at, damaged};

mod entries;
mod write;

pub use write::{Restoring, clear};

/// The file a data directory holds while it is being restored: a node does
/// not open one that has it.
pub const RESTORING: &str = "restoring";

/// The backups in one directory, one for each data directory's id.
#[derive(Debug)]
pub struct Backups {
    root: PathBuf,
    ids: Vec<String>,
}

/// Precomputed open-moment bounds for a segment and its closed followers.
#[derive(Clone, Copy, Debug)]
struct SegmentSummary {
    chain_end: u64,
    from_here: Option<(u64, u64)>,
    after_here: Option<(u64, u64)>,
}

/// One data directory's backup.
#[derive(Debug)]
pub struct Backup {
    directory: PathBuf,
    bases: Vec<Base>,
    /// Each segment's lines.
    log: BTreeMap<u64, Vec<Synced>>,
    /// Per-segment open-moment range and closed-chain end, built once at open.
    summaries: BTreeMap<u64, SegmentSummary>,
}

fn merge_range(a: Option<(u64, u64)>, b: Option<(u64, u64)>) -> Option<(u64, u64)> {
    match (a, b) {
        (Some((a_min, a_max)), Some((b_min, b_max))) => Some((a_min.min(b_min), a_max.max(b_max))),
        (Some(range), None) | (None, Some(range)) => Some(range),
        (None, None) => None,
    }
}

fn open_range<'a>(lines: impl Iterator<Item = &'a Synced>) -> Option<(u64, u64)> {
    let mut times = lines.filter(|line| !line.closed).map(|line| line.time);
    let first = times.next()?;
    Some(times.fold((first, first), |(min, max), time| {
        (min.min(time), max.max(time))
    }))
}

fn summarize_log(log: &BTreeMap<u64, Vec<Synced>>) -> BTreeMap<u64, SegmentSummary> {
    let mut summaries: BTreeMap<u64, SegmentSummary> = BTreeMap::new();
    for (&segment, written) in log.iter().rev() {
        let closed = written.last().is_some_and(|last| last.closed);
        let follower = closed
            .then(|| segment.checked_add(1))
            .flatten()
            .and_then(|next| summaries.get(&next).copied());
        let own = open_range(written.iter());
        let (chain_end, after_here) =
            follower.map_or((segment, None), |next| (next.chain_end, next.from_here));
        summaries.insert(
            segment,
            SegmentSummary {
                chain_end,
                from_here: merge_range(own, after_here),
                after_here,
            },
        );
    }
    summaries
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
    /// The last entry of a member's log that counts then (ADR-052).
    pub applied: Option<u64>,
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
        let log = read_log(&directory)?;
        let summaries = summarize_log(&log);
        Ok(Self {
            directory,
            bases,
            log,
            summaries,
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

    /// The open lines that start from `base`: where a copy ended. One goes on
    /// after a segment it closes, so the node held more by then.
    fn open_lines<'a>(&'a self, base: &'a Base) -> impl Iterator<Item = (u64, &'a Synced)> + 'a {
        self.lines(base).filter(|(_, line)| line.is_moment_of(base))
    }

    /// The last open moment starting from `base` not after `time`.
    fn at(&self, base: &Base, time: u64) -> Option<Moment> {
        if self.range(base).is_none_or(|(min, _)| min > time) {
            return None;
        }
        let (segment, line) = self
            .open_lines(base)
            .filter(|(_, line)| line.time <= time)
            .last()?;
        Some(Moment {
            time: line.time,
            base: base.clone(),
            until: (segment, line.length),
            applied: line.reach.map(|reach| reach.applied),
        })
    }

    /// All there is after `base`, a last copy that did not end included: the
    /// node as it was some time after the last moment. A member's copy that
    /// did not end does not say which entries count, so it adds none.
    fn newest(&self, base: &Base) -> Option<Moment> {
        if base.member.is_some() {
            return self.at(base, u64::MAX);
        }
        let mut last_line = None;
        let mut last_open_time = None;
        for (segment, line) in self.lines(base) {
            last_line = Some((segment, line));
            if !line.closed {
                last_open_time = Some(line.time);
            }
        }
        let (segment, line) = last_line?;
        Some(Moment {
            time: last_open_time.unwrap_or(line.time),
            base: base.clone(),
            until: (segment, line.length),
            applied: None,
        })
    }

    /// The earliest and latest moment that start from `base`.
    #[must_use]
    pub fn range(&self, base: &Base) -> Option<(u64, u64)> {
        if base.member.is_some() {
            // Which lines count depends on the base.
            return open_range(self.open_lines(base).map(|(_, line)| line));
        }
        let start = self.summaries.get(&base.segment)?;
        let (ready_seg, ready_len) = base.ready;
        if ready_seg < base.segment {
            return start.from_here;
        }
        if ready_seg > start.chain_end {
            return None;
        }
        let ready = self.summaries.get(&ready_seg)?;
        let ready_lines = self.log.get(&ready_seg)?;
        let own = open_range(ready_lines.iter().filter(|line| line.length >= ready_len));
        merge_range(own, ready.after_here)
    }

    /// The last moment not after `time` (ms), or without one all there is,
    /// which may hold changes made after the moment it names.
    ///
    /// # Errors
    /// [`BackupError::Before`] when every moment is after `time`, and
    /// [`BackupError::Refused`] when there is none at all.
    pub fn moment(&self, time: Option<u64>) -> Result<Moment, BackupError> {
        let found = self.bases.iter().rev().find_map(|base| match time {
            Some(time) => self.at(base, time),
            None => self.newest(base),
        });
        if let Some(moment) = found {
            return Ok(moment);
        }
        let first = self
            .bases
            .iter()
            .filter_map(|base| self.range(base).map(|(first, _)| first))
            .min();
        Err(first.map_or_else(
            || BackupError::Refused("the backup holds no whole base yet".to_owned()),
            |first| BackupError::Before { first },
        ))
    }

    /// Reads up to 32 bytes from the base's snapshot file so a caller can
    /// inspect its format version/level before restoring.
    ///
    /// # Errors
    /// [`BackupError::Io`] or [`BackupError::Damaged`] if the file cannot be
    /// read.
    pub fn snapshot_header(&self, base: &Base) -> Result<Option<Vec<u8>>, BackupError> {
        let Some(file) = base
            .files
            .iter()
            .find(|file| file.path.starts_with("snapshots/") && file.path.ends_with(".snapshot"))
        else {
            return Ok(None);
        };
        let path = self.directory.join("files").join(&file.digest);
        let size = usize::try_from(file.length.min(32)).unwrap_or(32);
        let mut handle = File::open(&path).map_err(at(&path))?;
        let mut bytes = vec![0; size];
        match handle.read_exact(&mut bytes) {
            Ok(()) => Ok(Some(bytes)),
            Err(error) if error.kind() == ErrorKind::UnexpectedEof => {
                Err(damaged(&path, "shorter than its base says"))
            }
            Err(error) => Err(at(&path)(error)),
        }
    }

    /// Writes the data directory as it was at `moment` to `target`, which is
    /// not there or empty, checking everything it copies. Until it is whole
    /// it holds [`RESTORING`]. A lone node's is whole then, and `None` is
    /// returned; of a member's, its snapshot is there and its log is not
    /// ([`Self::entries`]), and the caller ends what is returned once it made a
    /// lone node's directory of it (ADR-052).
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
    ) -> Result<Option<Restoring>, BackupError> {
        self.restore_with(moment, target, limits, true)
    }

    /// Writes the data directory as it was at `moment` to `target` without
    /// fsyncing files or directories, for scratch verification that removes
    /// `target` immediately after.
    ///
    /// # Errors
    /// As [`Self::restore`].
    pub fn restore_for_verify(
        &self,
        moment: &Moment,
        target: &Path,
        limits: GroupLogLimits,
    ) -> Result<Option<Restoring>, BackupError> {
        self.restore_with(moment, target, limits, false)
    }
}
