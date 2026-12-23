//! A node's backup directory (ADR-049): bases, each a list of the files a
//! snapshot needs with their checksums, and the log after them.
//!
//! `<backup dir>/<id>/` belongs to one data directory. `bases/` holds a list
//! for each base, `files/` the files' bytes under their SHA-256, `log/` the
//! log's segments byte for byte, each with the lines that say how far it was
//! copied and when. [`BackupDirectory`] writes it and [`Backups`] reads it;
//! what is not named by a whole list or a whole line does not exist. A group's
//! member backs itself up the same way, with its own snapshot's files and its
//! own log, whose lines also say which of its entries count (ADR-052).

use std::fmt;
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, Read};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Component, Path, PathBuf};

use sha2::{Digest, Sha256};

mod base;
mod directory;
mod identity;
mod kind;
mod links;
mod log;
mod restore;
mod synced;

pub use base::{Base, BaseFile, MemberBase};
pub use directory::BackupDirectory;
pub use identity::{identify, identity, restoring, same_disk};
pub use kind::{Founding, Kind, founding, kind};
pub use links::{HeldFile, Links};
pub use log::{BackupLog, Tail};
pub use restore::{Backup, Backups, Moment, RESTORING, Restoring, clear};
pub use synced::Reach;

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

fn directory_parent(directory: &Path) -> &Path {
    directory
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn create_directory_with(directory: &Path, durable: bool) -> Result<(), BackupError> {
    match DirBuilder::new().mode(0o700).create(directory) {
        Ok(()) if durable => sync_directory(directory_parent(directory)),
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists && directory.is_dir() => Ok(()),
        Err(error) => Err(at(directory)(error)),
    }
}

/// Creates `directory`, for its owner only; one already there is fine. Its
/// parent has to be there.
fn create_directory(directory: &Path) -> Result<(), BackupError> {
    create_directory_with(directory, true)
}

/// Creates `directory` and any missing ancestor directories, for their owner
/// only; ones already there are fine. When `durable` is true, syncs each
/// newly created directory's parent.
fn create_directories(directory: &Path, durable: bool) -> Result<(), BackupError> {
    if directory.as_os_str().is_empty() || directory.is_dir() {
        return Ok(());
    }
    if let Some(parent) = directory
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        create_directories(parent, durable)?;
    }
    create_directory_with(directory, durable)
}

/// Whether `inner` is `outer` or lies inside `outer`, canonicalizing existing
/// ancestors (resolving symlinks) and normalizing `.` / `..` on any missing
/// tail.
#[must_use]
pub fn contains_path(outer: &Path, inner: &Path) -> bool {
    resolve_path(inner).starts_with(resolve_path(outer))
}

const MAX_SYMLINK_HOPS: usize = 40;

enum ResolveStep {
    Done(PathBuf),
    Follow(PathBuf),
}

fn resolve_path(path: &Path) -> PathBuf {
    let mut current = if path.is_relative() {
        match std::env::current_dir() {
            Ok(cwd) => cwd.join(path),
            Err(_) => path.to_path_buf(),
        }
    } else {
        path.to_path_buf()
    };
    for hop in 0..=MAX_SYMLINK_HOPS {
        match resolve_step(&current, hop < MAX_SYMLINK_HOPS) {
            ResolveStep::Done(resolved) => return resolved,
            ResolveStep::Follow(next) => current = next,
        }
    }
    current
}

fn resolve_step(anchored: &Path, follow_symlinks: bool) -> ResolveStep {
    let mut components: Vec<Component<'_>> = anchored.components().collect();
    let mut prefix: PathBuf = components.iter().copied().collect();
    let mut suffix = Vec::new();
    loop {
        if let Ok(canonical) = fs::canonicalize(&prefix) {
            return ResolveStep::Done(apply_components(canonical, &suffix));
        }
        if follow_symlinks && let Some(next) = follow_dangling_symlink(&prefix, &suffix) {
            return ResolveStep::Follow(next);
        }
        let Some(last) = components.pop() else {
            return ResolveStep::Done(apply_components(PathBuf::new(), &suffix));
        };
        suffix.push(last);
        prefix = components.iter().copied().collect();
        if prefix.as_os_str().is_empty() {
            return ResolveStep::Done(apply_components(PathBuf::new(), &suffix));
        }
    }
}

fn follow_dangling_symlink(prefix: &Path, reversed_suffix: &[Component<'_>]) -> Option<PathBuf> {
    let meta = fs::symlink_metadata(prefix).ok()?;
    if !meta.file_type().is_symlink() {
        return None;
    }
    let target = fs::read_link(prefix).ok()?;
    let mut next = if !target.is_absolute()
        && let Some(parent) = prefix
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
    {
        fs::canonicalize(parent)
            .unwrap_or_else(|_| parent.to_path_buf())
            .join(target)
    } else {
        target
    };
    for component in reversed_suffix.iter().rev() {
        next.push(component.as_os_str());
    }
    Some(next)
}

fn apply_components(mut base: PathBuf, reversed_suffix: &[Component<'_>]) -> PathBuf {
    for component in reversed_suffix.iter().rev() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                base.pop();
            }
            Component::Normal(part) => base.push(part),
            Component::RootDir | Component::Prefix(_) => base.push(component.as_os_str()),
        }
    }
    base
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

/// Reads exactly `length` bytes of the file at `path` in pieces into `buffer`,
/// handing each to `piece`; returns their SHA-256. When `short_is_damaged` is
/// true, hitting EOF early returns [`BackupError::Damaged`].
fn read_pieces_into(
    path: &Path,
    length: u64,
    buffer: &mut Vec<u8>,
    short_is_damaged: bool,
    mut piece: impl FnMut(&[u8]) -> Result<(), BackupError>,
) -> Result<String, BackupError> {
    let mut file = File::open(path).map_err(at(path))?;
    let mut hasher = Sha256::new();
    let mut left = length;
    while left > 0 {
        let size = usize::try_from(left).map_or(PIECE_BYTES, |left| left.min(PIECE_BYTES));
        if buffer.len() < size {
            buffer.resize(size, 0);
        }
        let slice = buffer.get_mut(..size).unwrap_or_default();
        match file.read_exact(slice) {
            Ok(()) => {}
            Err(error) if short_is_damaged && error.kind() == io::ErrorKind::UnexpectedEof => {
                return Err(damaged(path, "shorter than its base says"));
            }
            Err(error) => return Err(at(path)(error)),
        }
        let slice: &[u8] = slice;
        hasher.update(slice);
        left = left.saturating_sub(u64::try_from(size).unwrap_or(u64::MAX));
        piece(slice)?;
    }
    Ok(hex(&hasher.finalize()))
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::directory_parent;

    #[test]
    fn single_component_relative_directory_syncs_dot_parent() {
        assert_eq!(directory_parent(Path::new("target")), Path::new("."));
        assert_eq!(directory_parent(Path::new("target/")), Path::new("."));
        assert_eq!(directory_parent(Path::new("./target")), Path::new("."));
        assert_eq!(directory_parent(Path::new("a/b")), Path::new("a"));
        assert_eq!(directory_parent(Path::new("/a")), Path::new("/"));
    }
}
