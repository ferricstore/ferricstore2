//! Writing a restored data directory from a backup's base and log segments,
//! and clearing a scratch restore directory.

use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, ErrorKind, Write};
use std::path::{Path, PathBuf};

use crate::log::{GroupLogLimits, stream_whole_blocks};

use super::super::directory::{SEGMENT, numbered};
use super::super::{
    BackupError, at, create_directories, create_directory_with, damaged, private, read_pieces_into,
    sync_directory,
};
use super::{Backup, Moment, RESTORING};

const MIN_SEGMENT_IO_BUFFER_BYTES: usize = 64 * 1024;
const RESTORE_IO_BUF_BYTES: usize = 256 * 1024;

fn segment_io_capacity(length: u64) -> usize {
    usize::try_from(length)
        .unwrap_or(RESTORE_IO_BUF_BYTES)
        .clamp(MIN_SEGMENT_IO_BUFFER_BYTES, RESTORE_IO_BUF_BYTES)
}

/// A directory a member's backup is being restored into (ADR-052): it holds the
/// member's snapshot and the mark that it is not whole. Dropped, it keeps both.
#[must_use = "the directory is not a node's until this is finished"]
#[derive(Debug)]
pub struct Restoring {
    data: PathBuf,
    durable: bool,
}

impl Restoring {
    /// The directory.
    #[must_use]
    pub fn data(&self) -> &Path {
        &self.data
    }

    /// The directory is a lone node's now: removes the member's snapshot, then
    /// the mark.
    ///
    /// # Errors
    /// [`BackupError::Io`] when something cannot be removed.
    pub fn finish(self) -> Result<(), BackupError> {
        let snapshots = self.data.join("group-snapshots");
        match fs::remove_dir_all(&snapshots) {
            Err(error) if error.kind() != ErrorKind::NotFound => {
                return Err(at(&snapshots)(error));
            }
            _ => {}
        }
        if self.durable {
            sync_directory(&self.data)?;
        }
        self.unmark()
    }

    fn unmark(&self) -> Result<(), BackupError> {
        let marker = self.data.join(RESTORING);
        fs::remove_file(&marker).map_err(at(&marker))?;
        if self.durable {
            sync_directory(&self.data)?;
        }
        Ok(())
    }
}

impl Backup {
    pub(super) fn restore_with(
        &self,
        moment: &Moment,
        target: &Path,
        limits: GroupLogLimits,
        durable: bool,
    ) -> Result<Option<Restoring>, BackupError> {
        prepare(target, durable)?;
        let mut buffer = Vec::new();
        let mut parents = BTreeSet::new();
        for file in &moment.base.files {
            let source = self.directory.join("files").join(&file.digest);
            let path = target.join(&file.path);
            if let Some(parent) = path.parent() {
                create_directories(parent, durable)?;
                parents.extend((parent != target).then(|| parent.to_path_buf()));
            }
            let mut out = private().create_new(true).open(&path).map_err(at(&path))?;
            let digest = read_pieces_into(&source, file.length, &mut buffer, true, |piece| {
                out.write_all(piece).map_err(at(&path))
            })?;
            if digest != file.digest {
                return Err(damaged(&source, "its bytes are not those it was named for"));
            }
            if durable {
                out.sync_all().map_err(at(&path))?;
            }
        }
        if moment.base.member.is_none() {
            self.restore_log(moment, target, limits, durable)?;
            for part in ["snapshots", "stubs", "cold", "log"] {
                let part = target.join(part);
                create_directories(&part, durable)?;
                parents.insert(part);
            }
        }
        if durable {
            for parent in parents {
                sync_directory(&parent)?;
            }
            sync_directory(target)?;
        }
        let restoring = Restoring {
            data: target.to_path_buf(),
            durable,
        };
        if moment.base.member.is_some() {
            return Ok(Some(restoring));
        }
        restoring.unmark()?;
        Ok(None)
    }

    /// The segments of `moment`'s log, each with how much of it is meant: all
    /// that was copied, the last one cut where it was then.
    pub(super) fn segments(
        &self,
        moment: &Moment,
    ) -> Result<Vec<(u64, PathBuf, u64)>, BackupError> {
        let (last, cut) = moment.until;
        (moment.base.segment..=last)
            .map(|segment| {
                let source = numbered(&self.directory.join("log"), segment, SEGMENT);
                let copied = self.log.get(&segment).and_then(|lines| lines.last());
                let length = match copied {
                    _ if segment == last => cut,
                    Some(line) => line.length,
                    None => return Err(damaged(&source, "its lines are missing")),
                };
                Ok((segment, source, length))
            })
            .collect()
    }

    /// Copies the log of `moment`, its last segment cut where it was then.
    fn restore_log(
        &self,
        moment: &Moment,
        target: &Path,
        limits: GroupLogLimits,
        durable: bool,
    ) -> Result<(), BackupError> {
        let log = target.join("log");
        create_directories(&log, durable)?;
        let mut buffer = Vec::new();
        for (segment, source, length) in self.segments(moment)? {
            let path = numbered(&log, segment, SEGMENT);
            restore_segment(
                &source,
                &path,
                length,
                limits.max_block_bytes,
                durable,
                &mut buffer,
            )?;
        }
        Ok(())
    }
}

/// Streams `length` bytes of `source` into `path`, checking that every block
/// is whole.
fn restore_segment(
    source: &Path,
    path: &Path,
    length: u64,
    max_block_bytes: usize,
    durable: bool,
    buffer: &mut Vec<u8>,
) -> Result<(), BackupError> {
    let io_capacity = segment_io_capacity(length);
    let mut reader = BufReader::with_capacity(io_capacity, File::open(source).map_err(at(source))?);
    let mut out = BufWriter::with_capacity(
        io_capacity,
        private().create_new(true).open(path).map_err(at(path))?,
    );
    let mut write_error: Option<io::Error> = None;
    let streamed =
        stream_whole_blocks(&mut reader, length, max_block_bytes, buffer, &mut |piece| {
            out.write_all(piece).map_err(|error| {
                let kind = error.kind();
                write_error = Some(error);
                io::Error::from(kind)
            })
        });
    let whole = match streamed {
        Ok(whole) => whole,
        Err(error) => {
            if let Some(write_err) = write_error {
                return Err(at(path)(write_err));
            }
            return Err(at(source)(error));
        }
    };
    if !whole {
        return Err(damaged(source, "its blocks are not whole"));
    }
    out.flush().map_err(at(path))?;
    if durable {
        out.get_ref().sync_all().map_err(at(path))?;
    }
    Ok(())
}

/// Ensures `target` contains nothing other than `lost+found` and [`RESTORING`].
fn check_empty(target: &Path) -> Result<(), BackupError> {
    for entry in fs::read_dir(target).map_err(at(target))? {
        let name = entry.map_err(at(target))?.file_name();
        // What a new ext4 volume holds, plus our own marker once acquired.
        let allowed = name
            .to_str()
            .is_some_and(|name| name == "lost+found" || name == RESTORING);
        if !allowed {
            return Err(BackupError::Refused(format!(
                "{} is not empty: a restore needs a new data directory",
                target.display()
            )));
        }
    }
    Ok(())
}

/// Makes `target` and marks it as being restored.
fn prepare(target: &Path, durable: bool) -> Result<(), BackupError> {
    if target.exists() {
        check_empty(target)?;
    } else {
        create_directory_with(target, durable)?;
    }
    let marker = target.join(RESTORING);
    let mut file = match private().create_new(true).open(&marker) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {
            return Err(BackupError::Refused(format!(
                "{} is already being restored into",
                target.display()
            )));
        }
        Err(error) => return Err(at(&marker)(error)),
    };
    if let Err(error) = check_empty(target) {
        drop(file);
        drop(fs::remove_file(&marker));
        return Err(error);
    }
    file.write_all(
        b"A restore into this directory has not finished. Empty it and restore again.\n",
    )
    .map_err(at(&marker))?;
    if durable {
        file.sync_all().map_err(at(&marker))?;
        sync_directory(target)?;
    }
    Ok(())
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

#[cfg(test)]
mod tests {
    use super::{MIN_SEGMENT_IO_BUFFER_BYTES, RESTORE_IO_BUF_BYTES, segment_io_capacity};

    #[test]
    fn segment_io_capacity_clamps_to_bounded_range() {
        assert_eq!(segment_io_capacity(0), MIN_SEGMENT_IO_BUFFER_BYTES);
        assert_eq!(segment_io_capacity(1024), MIN_SEGMENT_IO_BUFFER_BYTES);
        assert_eq!(segment_io_capacity(128 * 1024), 128 * 1024);
        assert_eq!(segment_io_capacity(256 * 1024), RESTORE_IO_BUF_BYTES);
        assert_eq!(segment_io_capacity(8 * 1024 * 1024), RESTORE_IO_BUF_BYTES);
        assert_eq!(segment_io_capacity(u64::MAX), RESTORE_IO_BUF_BYTES);
    }
}
