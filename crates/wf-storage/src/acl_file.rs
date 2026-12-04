//! The users' file, `acl.conf` in the data directory (ADR-030), as
//! Elixir's ACL keeps it: written whole or not at all (a new file readable
//! by its owner only, synced, renamed over the last, the directory synced),
//! and read up to 50 MB; a symbolic link in its place is neither read nor
//! replaced.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

/// The file's name in the data directory.
pub const FILE_NAME: &str = "acl.conf";
/// The largest file read, as Elixir's.
pub const MAX_BYTES: u64 = 50_000_000;

/// Why the file was not read, each in Elixir's words.
#[derive(Debug, PartialEq, Eq)]
pub enum AclFileError {
    /// There is none.
    Missing,
    /// It holds more than [`MAX_BYTES`].
    TooLarge(u64),
    /// A symbolic link stands in its place.
    Symlink,
    /// It could not be read.
    Io(String),
}

impl fmt::Display for AclFileError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing => formatter.write_str("ERR There is no ACL file to load"),
            Self::TooLarge(bytes) => write!(
                formatter,
                "ERR ACL file too large ({bytes} bytes, max {MAX_BYTES})"
            ),
            Self::Symlink => {
                formatter.write_str("ERR ACL file path is a symlink, refusing for security")
            }
            Self::Io(error) => write!(formatter, "ERR Cannot read ACL file: {error}"),
        }
    }
}

impl std::error::Error for AclFileError {}

fn path(directory: &Path) -> PathBuf {
    directory.join(FILE_NAME)
}

/// Whether a symbolic link stands where the file goes.
fn linked(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(metadata.file_type().is_symlink()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

/// A new file only its owner may read or write.
fn create_private(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)
}

/// Writes `contents` as the file in `directory`, replacing the last whole.
///
/// # Errors
/// A symbolic link in the file's place, or a create, write, sync or rename
/// that failed; the last file stays as it was.
pub fn save(directory: &Path, contents: &[u8]) -> io::Result<()> {
    let target = path(directory);
    if linked(&target)? {
        return Err(io::Error::other(
            "ACL file path is a symlink, refusing for security",
        ));
    }
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let temp = directory.join(format!("{FILE_NAME}.tmp.{}.{nanos}", std::process::id()));
    let written = create_private(&temp).and_then(|mut file| {
        file.write_all(contents)?;
        file.sync_all()
    });
    if let Err(error) = written.and_then(|()| fs::rename(&temp, &target)) {
        // The temporary file may not exist; the error that matters is the write's.
        let _removed = fs::remove_file(&temp);
        return Err(error);
    }
    File::open(directory).and_then(|handle| handle.sync_all())
}

/// The file in `directory`, whole.
///
/// # Errors
/// [`AclFileError`]: none, too large, a symbolic link, or unreadable.
pub fn read(directory: &Path) -> Result<Vec<u8>, AclFileError> {
    let target = path(directory);
    let metadata = match fs::symlink_metadata(&target) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Err(AclFileError::Missing);
        }
        Err(error) => return Err(AclFileError::Io(error.to_string())),
    };
    if metadata.file_type().is_symlink() {
        return Err(AclFileError::Symlink);
    }
    if metadata.len() > MAX_BYTES {
        return Err(AclFileError::TooLarge(metadata.len()));
    }
    let mut contents = Vec::new();
    File::open(&target)
        .and_then(|file| {
            file.take(MAX_BYTES.saturating_add(1))
                .read_to_end(&mut contents)
        })
        .map_err(|error| AclFileError::Io(error.to_string()))?;
    let length = u64::try_from(contents.len()).unwrap_or(u64::MAX);
    if length > MAX_BYTES {
        return Err(AclFileError::TooLarge(length));
    }
    Ok(contents)
}
