//! A node's backup directory (ADR-049): bases, each a list of the files a
//! snapshot needs with their checksums, and the log after them.
//!
//! `<backup dir>/<id>/` belongs to one data directory. `bases/` holds a list
//! for each base, `files/` the files' bytes under their SHA-256, `log/` the
//! log's segments byte for byte, each with the lines that say how far it was
//! copied and when. [`BackupDirectory`] writes it and [`Backups`] reads it;
//! what is not named by a whole list or a whole line does not exist.

use std::fmt;
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, Read};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::Path;

use sha2::{Digest, Sha256};

mod base;
mod directory;
mod identity;
mod links;
mod log;
mod restore;
mod synced;

pub use base::{Base, BaseFile};
pub use directory::BackupDirectory;
pub use identity::{identify, identity, restoring, same_disk};
pub use links::{HeldFile, Links};
pub use log::{BackupLog, Tail};
pub use restore::{Backup, Backups, Moment, RESTORING, clear};

/// Bytes copied before other work gets a turn, and read at once.
const PIECE_BYTES: usize = 8 * 1024 * 1024;

/// Why a backup was not written or read.
#[derive(Debug)]
pub enum BackupError {
    /// A file could not be read or written; names it.
    Io(String),
    /// Another node writes this backup.
    Held,
    /// The backup is not what was written; names what differs.
    Damaged(String),
    /// What was asked for cannot be done; says why.
    Refused(String),
    /// The moment asked for is before the first one held.
    Before {
        /// The first moment held, in milliseconds since 1970.
        first: u64,
    },
    /// The node is stopping.
    Stopped,
}

impl fmt::Display for BackupError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(why) => write!(formatter, "backup: {why}"),
            Self::Held => formatter.write_str("another node writes this backup"),
            Self::Damaged(what) => write!(formatter, "the backup is damaged: {what}"),
            Self::Refused(why) => formatter.write_str(why),
            Self::Before { first } => write!(
                formatter,
                "the backup holds nothing that early: its first moment is {first} ms"
            ),
            Self::Stopped => formatter.write_str("the node is stopping"),
        }
    }
}

impl std::error::Error for BackupError {}

/// Names `path` in the failure of what was done to it.
fn at(path: &Path) -> impl FnOnce(io::Error) -> BackupError + '_ {
    move |error| BackupError::Io(format!("{}: {error}", path.display()))
}

fn damaged(path: &Path, what: &str) -> BackupError {
    BackupError::Damaged(format!("{}: {what}", path.display()))
}

fn sync_directory(directory: &Path) -> Result<(), BackupError> {
    File::open(directory)
        .and_then(|handle| handle.sync_all())
        .map_err(at(directory))
}

/// Creates `directory`, for its owner only; one already there is fine. Its
/// parent has to be there.
fn create_directory(directory: &Path) -> Result<(), BackupError> {
    match DirBuilder::new().mode(0o700).create(directory) {
        Ok(()) => directory.parent().map_or(Ok(()), sync_directory),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists && directory.is_dir() => Ok(()),
        Err(error) => Err(at(directory)(error)),
    }
}

/// How a file only its owner may read is written.
fn private() -> OpenOptions {
    let mut options = OpenOptions::new();
    options.write(true).mode(0o600);
    options
}

/// The number `name` stands for: twenty digits and `suffix`.
fn number(name: &str, suffix: &str) -> Option<u64> {
    let digits = name.strip_suffix(suffix)?;
    let all_digits = digits.len() == 20 && digits.bytes().all(|byte| byte.is_ascii_digit());
    all_digits.then(|| digits.parse().ok()).flatten()
}

/// The numbers of the files in `directory` that end in `suffix`, in order.
fn numbers(directory: &Path, suffix: &str) -> Result<Vec<u64>, BackupError> {
    let mut found = Vec::new();
    for entry in fs::read_dir(directory).map_err(at(directory))? {
        let name = entry.map_err(at(directory))?.file_name();
        found.extend(name.to_str().and_then(|name| number(name, suffix)));
    }
    found.sort_unstable();
    Ok(found)
}

fn hex(digest: &[u8]) -> String {
    use std::fmt::Write as _;

    let mut text = String::with_capacity(digest.len().saturating_mul(2));
    for byte in digest {
        // Writing to a string does not fail.
        let _written = write!(text, "{byte:02x}");
    }
    text
}

/// Reads exactly `length` bytes of the file at `path` in pieces, handing each
/// to `piece`; returns their SHA-256.
fn read_pieces(
    path: &Path,
    length: u64,
    mut piece: impl FnMut(&[u8]) -> Result<(), BackupError>,
) -> Result<String, BackupError> {
    let mut file = File::open(path).map_err(at(path))?;
    let mut hasher = Sha256::new();
    let mut left = length;
    let mut buffer = Vec::new();
    while left > 0 {
        let size = usize::try_from(left).map_or(PIECE_BYTES, |left| left.min(PIECE_BYTES));
        buffer.resize(size, 0);
        file.read_exact(&mut buffer).map_err(at(path))?;
        hasher.update(&buffer);
        left = left.saturating_sub(u64::try_from(size).unwrap_or(u64::MAX));
        piece(&buffer)?;
    }
    Ok(hex(&hasher.finalize()))
}
