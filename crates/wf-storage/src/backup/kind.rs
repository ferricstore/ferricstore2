//! Whose a data directory is (ADR-052): a lone node's and a group member's
//! hold other files, and neither kind of node starts on the other's. A member
//! that founds its group with a lone node's data changes the directory from
//! one to the other under the mark `founding`.

use std::fs;
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};

use super::directory::remove;
use super::{BackupError, at, identity, links::Links, private, sync_directory};

/// The file a data directory holds while a member founds its group with it.
const FOUNDING: &str = "founding";

/// What a lone node starts from, and what a member does; either has `cold/`.
const ALONE: [&str; 2] = ["log", "snapshots"];
const MEMBER: [&str; 2] = ["group", "group-snapshots"];

/// Whose a data directory is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// No one's yet.
    Empty,
    /// A lone node's.
    Alone,
    /// A group member's.
    Member,
    /// It holds both kinds of data, as only a release from before ADR-052
    /// left it: that let either kind of node start beside the other's.
    Both,
}

/// Whether `directory` holds a file; none when it is not there.
fn holds_a_file(directory: &Path) -> Result<bool, BackupError> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(at(directory)(error)),
    };
    for entry in entries {
        let entry = entry.map_err(at(directory))?;
        if entry.file_type().map_err(at(directory))?.is_file() {
            return Ok(true);
        }
    }
    Ok(false)
}

fn any_holds_a_file(data: &Path, stores: [&str; 2]) -> Result<bool, BackupError> {
    for store in stores {
        if holds_a_file(&data.join(store))? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whose the data directory `data` is, by the files in it.
///
/// # Errors
/// [`BackupError::Io`] when it cannot be listed.
pub fn kind(data: &Path) -> Result<Kind, BackupError> {
    let alone = any_holds_a_file(data, ALONE)?;
    let member = any_holds_a_file(data, MEMBER)?;
    Ok(match (alone, member) {
        (false, false) => Kind::Empty,
        (true, false) => Kind::Alone,
        (false, true) => Kind::Member,
        (true, true) => Kind::Both,
    })
}

/// Whether a member began to found its group with `data` and did not end it.
#[must_use]
pub fn founding(data: &Path) -> bool {
    data.join(FOUNDING).exists()
}

/// A lone node's data directory on its way to being a group member's. Dropped
/// unfinished, it stays marked, and the member goes on when it starts again.
#[derive(Debug)]
pub struct Founding {
    data: PathBuf,
}

impl Founding {
    /// Marks `data`, before anything in it changes.
    ///
    /// # Errors
    /// [`BackupError::Io`] when the mark cannot be written.
    pub fn begin(data: &Path) -> Result<Self, BackupError> {
        let mark = data.join(FOUNDING);
        let mut file = private()
            .create(true)
            .truncate(true)
            .open(&mark)
            .map_err(at(&mark))?;
        file.write_all(
            b"A group is being founded with this directory. Start it as the same member again.\n",
        )
        .and_then(|()| file.sync_all())
        .map_err(at(&mark))?;
        sync_directory(data)?;
        Ok(Self {
            data: data.to_path_buf(),
        })
    }

    /// Removes the lone node's files, its data being in the group's snapshot
    /// by now, then the mark. The directory's id goes too: a backup under it
    /// is of another log. Cold files stay for the member, which removes what
    /// it does not name.
    ///
    /// # Errors
    /// [`BackupError::Io`] when something cannot be removed.
    pub fn finish(self) -> Result<(), BackupError> {
        for store in ["log", "snapshots", "stubs"] {
            let store = self.data.join(store);
            match fs::remove_dir_all(&store) {
                Err(error) if error.kind() != ErrorKind::NotFound => {
                    return Err(at(&store)(error));
                }
                _ => {}
            }
        }
        remove(&identity::path(&self.data))?;
        Links::clear(&self.data)?;
        sync_directory(&self.data)?;
        remove(&self.data.join(FOUNDING))?;
        sync_directory(&self.data)
    }
}
