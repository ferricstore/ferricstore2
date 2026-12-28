//! The log's side of a backup: segments copied as they grow, each with the
//! lines that say how far.

use std::fs::{self, File};
use std::io::{ErrorKind, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use crate::unsynced::Unsynced;

use super::directory::{LINES, SEGMENT, lines, numbered, remove};
use super::synced::{Reach, Synced};
use super::{BackupError, at, damaged, numbers, private, sync_directory};

/// Where the log in a backup ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tail {
    /// The last segment.
    pub segment: u64,
    /// Its length there.
    pub length: u64,
    /// Whether it is whole, so the log goes on in the next one.
    pub closed: bool,
}

#[derive(Debug)]
struct OpenSegment {
    number: u64,
    file: File,
    /// Whether `<number>.wfgl`'s directory entry is durable in `log/`.
    segment_dir_synced: bool,
    /// Reusable append handle for `<number>.synced`.
    lines_file: Option<File>,
    /// Whether `<number>.synced`'s directory entry is durable in `log/`.
    lines_dir_synced: bool,
}

impl OpenSegment {
    fn lines_file(&mut self, path: &Path) -> Result<&mut File, BackupError> {
        let file = self.lines_file.take().map_or_else(
            || {
                private()
                    .append(true)
                    .create(true)
                    .open(path)
                    .map_err(at(path))
            },
            Ok,
        )?;
        Ok(self.lines_file.insert(file))
    }
}

/// The log of a backup, as its node writes it.
#[derive(Debug)]
pub struct BackupLog {
    directory: PathBuf,
    unsynced: Unsynced,
    /// The segment written last.
    segment: Option<OpenSegment>,
}

impl BackupLog {
    pub(super) fn new(directory: &Path, unsynced: Unsynced) -> Self {
        Self {
            directory: directory.to_path_buf(),
            unsynced,
            segment: None,
        }
    }

    fn path(&self, segment: u64, suffix: &str) -> PathBuf {
        numbered(&self.directory.join("log"), segment, suffix)
    }

    /// Where the log ends, after what a crash left past its last whole line
    /// is cut; `None` when there is no log.
    ///
    /// # Errors
    /// [`BackupError::Io`], and [`BackupError::Damaged`] for lines that were
    /// not written so or a segment shorter than they say.
    pub fn tail(&mut self) -> Result<Option<Tail>, BackupError> {
        self.segment = None;
        let log = self.directory.join("log");
        // Make directory entries from before a crash durable before scanning.
        sync_directory(&log)?;
        let mut removed_orphan = false;
        for segment in numbers(&log, LINES)? {
            let segment_path = self.path(segment, SEGMENT);
            if !segment_path.try_exists().map_err(at(&segment_path))? {
                remove(&self.path(segment, LINES))?;
                removed_orphan = true;
            }
        }
        if removed_orphan {
            sync_directory(&log)?;
        }
        let mut segments = numbers(&log, SEGMENT)?;
        let highest = segments.last().copied();
        while let Some(segment) = segments.pop() {
            let path = self.path(segment, SEGMENT);
            let names = self.path(segment, LINES);
            let allow_torn_tail = highest == Some(segment);
            let found = lines(&self.directory, segment, allow_torn_tail)?;
            let (Some(last), whole) = (found.0.last(), found.1) else {
                remove(&names)?;
                sync_directory(&log)?;
                remove(&path)?;
                sync_directory(&log)?;
                continue;
            };
            let whole = u64::try_from(whole).unwrap_or(u64::MAX);
            if !cut(&path, last.length)? || !cut(&names, whole)? {
                return Err(damaged(&path, "shorter than its lines say"));
            }
            return Ok(Some(Tail {
                segment,
                length: last.length,
                closed: last.closed,
            }));
        }
        Ok(None)
    }

    /// The first segment the log goes on from without a gap up to `last`.
    ///
    /// # Errors
    /// As [`Self::tail`].
    pub fn unbroken_from(&self, last: u64) -> Result<u64, BackupError> {
        let mut first = last;
        while let Some(before) = first.checked_sub(1) {
            let path = self.path(before, SEGMENT);
            if !path.try_exists().map_err(at(&path))? {
                break;
            }
            let (written, _) = lines(&self.directory, before, false)?;
            if !written.last().is_some_and(|line| line.closed) {
                break;
            }
            first = before;
        }
        Ok(first)
    }

    /// The entry a member's log goes on from (ADR-052), as the lines from
    /// `segment` on say; 0 when none does. The member's own log may not hold
    /// the gap any more that one of them was written for. Read after
    /// [`Self::tail`], which cuts a line a crash left.
    ///
    /// # Errors
    /// As [`Self::tail`].
    pub fn goes_on_from(&self, segment: u64) -> Result<u64, BackupError> {
        let mut from = 0;
        for at in numbers(&self.directory.join("log"), LINES)? {
            if at >= segment {
                let (written, _) = lines(&self.directory, at, false)?;
                let reached = written.iter().filter_map(|line| line.reach);
                from = reached.map(|reach| reach.from).fold(from, u64::max);
            }
        }
        Ok(from)
    }

    /// `length` bytes of `segment` from `offset`, as copied.
    ///
    /// # Errors
    /// [`BackupError::Io`] when they cannot be read.
    pub fn read(&self, segment: u64, offset: u64, length: usize) -> Result<Vec<u8>, BackupError> {
        let mut bytes = vec![0; length];
        self.read_into(segment, offset, &mut bytes)?;
        Ok(bytes)
    }

    /// Reads `buffer.len()` bytes of `segment` from `offset` into `buffer`,
    /// as copied.
    ///
    /// # Errors
    /// [`BackupError::Io`] when they cannot be read.
    pub fn read_into(
        &self,
        segment: u64,
        offset: u64,
        buffer: &mut [u8],
    ) -> Result<(), BackupError> {
        let path = self.path(segment, SEGMENT);
        File::open(&path)
            .and_then(|file| file.read_exact_at(buffer, offset))
            .map_err(at(&path))
    }

    /// The durable length of a closed segment in the backup, or `None` if
    /// the segment is not closed or absent.
    ///
    /// # Errors
    /// [`BackupError::Io`] or [`BackupError::Damaged`] if the lines are
    /// damaged or the segment file is shorter than its closed line says.
    pub fn closed_length(&self, segment: u64) -> Result<Option<u64>, BackupError> {
        let (written, _) = lines(&self.directory, segment, false)?;
        let Some(last) = written.last().filter(|line| line.closed) else {
            return Ok(None);
        };
        let path = self.path(segment, SEGMENT);
        let length = match fs::metadata(&path) {
            Ok(metadata) => metadata.len(),
            Err(error) if error.kind() == ErrorKind::NotFound => {
                return Err(damaged(&path, "missing for its closed lines"));
            }
            Err(error) => return Err(at(&path)(error)),
        };
        if length < last.length {
            return Err(damaged(&path, "shorter than its lines say"));
        }
        Ok(Some(last.length))
    }

    fn ensure_open(&mut self, segment: u64) -> Result<&mut OpenSegment, BackupError> {
        if let Some(open) = self.segment.take()
            && open.number == segment
        {
            return Ok(self.segment.insert(open));
        }
        let path = self.path(segment, SEGMENT);
        let file = private()
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(at(&path))?;
        Ok(self.segment.insert(OpenSegment {
            number: segment,
            file,
            segment_dir_synced: false,
            lines_file: None,
            lines_dir_synced: false,
        }))
    }

    /// Writes `bytes` of `segment` at `offset`; they count once
    /// [`Self::synced`] says so.
    ///
    /// # Errors
    /// [`BackupError::Io`] when they cannot be written.
    pub fn append(&mut self, segment: u64, offset: u64, bytes: &[u8]) -> Result<(), BackupError> {
        let path = self.path(segment, SEGMENT);
        let due = self.unsynced.due(bytes.len());
        let file = &self.ensure_open(segment)?.file;
        file.write_all_at(bytes, offset)
            .and_then(|()| if due { file.sync_data() } else { Ok(()) })
            .map_err(at(&path))
    }

    /// Makes `segment` durable up to `length` and adds its line: at `time`
    /// the node's log held no durable change that is not in it. `closed` says
    /// the segment is whole.
    ///
    /// # Errors
    /// [`BackupError::Io`] when a write or sync fails.
    pub fn synced(
        &mut self,
        segment: u64,
        length: u64,
        time: u64,
        closed: bool,
    ) -> Result<(), BackupError> {
        let line = Synced {
            time,
            length,
            closed,
            reach: None,
        };
        self.add(segment, line)
    }

    /// As [`Self::synced`], where a copy of a member's log ended (ADR-052):
    /// at `time` no change was committed that is not among the entries that
    /// count, as `reach` says.
    ///
    /// # Errors
    /// As [`Self::synced`].
    pub fn reached(
        &mut self,
        segment: u64,
        length: u64,
        time: u64,
        reach: Reach,
    ) -> Result<(), BackupError> {
        let line = Synced {
            time,
            length,
            closed: false,
            reach: Some(reach),
        };
        self.add(segment, line)
    }

    fn add(&mut self, segment: u64, line: Synced) -> Result<(), BackupError> {
        let path = self.path(segment, SEGMENT);
        let names = self.path(segment, LINES);
        let log = self.directory.join("log");
        // Opens the segment, and makes one that was closed empty.
        let open = self.ensure_open(segment)?;
        open.file.sync_all().map_err(at(&path))?;
        if !open.segment_dir_synced {
            sync_directory(&log)?;
            open.segment_dir_synced = true;
        }
        let lines_file = open.lines_file(&names)?;
        lines_file
            .write_all(line.encode().as_bytes())
            .and_then(|()| lines_file.sync_all())
            .map_err(at(&names))?;
        if !open.lines_dir_synced {
            sync_directory(&log)?;
            open.lines_dir_synced = true;
        }
        Ok(())
    }
}

/// Cuts the file at `path` back to `length`; whether it was that long.
fn cut(path: &Path, length: u64) -> Result<bool, BackupError> {
    let file = private().open(path).map_err(at(path))?;
    let whole = file.metadata().map_err(at(path))?.len();
    if whole > length {
        file.set_len(length)
            .and_then(|()| file.sync_all())
            .map_err(at(path))?;
    }
    Ok(whole >= length)
}
