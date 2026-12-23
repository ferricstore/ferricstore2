//! A data directory's id and whether it is whole: what a backup needs to know
//! of the directory it is taken from or restored to.

use std::fs;
use std::io::{ErrorKind, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use super::{BackupError, RESTORING, at, damaged, private, sync_directory};

const NAME: &str = "identity";
const TEMP: &str = "identity.tmp";
const FIRST: &str = "ferricstore2-identity 1 ";

/// Whether `id` is a valid backup id: non-empty, ASCII hex digits and `-`.
pub(super) fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
}

/// The file that holds `data`'s id.
pub(super) fn path(data: &Path) -> PathBuf {
    data.join(NAME)
}

/// The id of the data directory `data`; `None` when it has none yet.
///
/// # Errors
/// [`BackupError::Io`] when it cannot be read, and [`BackupError::Damaged`]
/// when it is not one a node wrote.
pub fn identity(data: &Path) -> Result<Option<String>, BackupError> {
    let path = path(data);
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) if error.kind() == ErrorKind::InvalidData => {
            return Err(damaged(&path, "not an id"));
        }
        Err(error) => return Err(at(&path)(error)),
    };
    text.strip_prefix(FIRST)
        .and_then(|rest| rest.strip_suffix('\n'))
        .filter(|id| valid_id(id))
        .map(|id| Some(id.to_owned()))
        .ok_or_else(|| damaged(&path, "not an id"))
}

/// Gives the data directory `data` the id `id`, whole or not at all.
///
/// # Errors
/// [`BackupError::Refused`] when `id` is not a valid backup id, and
/// [`BackupError::Io`] when it cannot be written.
pub fn identify(data: &Path, id: &str) -> Result<(), BackupError> {
    if !valid_id(id) {
        return Err(BackupError::Refused(format!("invalid backup id: {id:?}")));
    }
    let temp = data.join(TEMP);
    let path = path(data);
    let mut file = private()
        .create(true)
        .truncate(true)
        .open(&temp)
        .map_err(at(&temp))?;
    file.write_all(format!("{FIRST}{id}\n").as_bytes())
        .and_then(|()| file.sync_all())
        .map_err(at(&temp))?;
    fs::rename(&temp, &path).map_err(at(&path))?;
    sync_directory(data)
}

/// Whether a restore into `data` did not finish.
#[must_use]
pub fn restoring(data: &Path) -> bool {
    data.join(RESTORING).exists()
}

/// Whether `one` and `other` are on the same file system, as far as can be
/// told: losing its disk then loses both.
#[must_use]
pub fn same_disk(one: &Path, other: &Path) -> bool {
    match (fs::metadata(one), fs::metadata(other)) {
        (Ok(one), Ok(other)) => one.dev() == other.dev(),
        _ => false,
    }
}
