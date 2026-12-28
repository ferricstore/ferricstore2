//! A replicated group's snapshots (ADR-018), written and read as streams so
//! no snapshot is ever in memory whole.
//!
//! A file is the magic bytes, the snapshot's id, its stored body's length,
//! the length a reader gets, the body, and a SHA-256 over the magic bytes,
//! the id, the body and the two lengths. The lengths go into their place
//! last, so a body streams out before its size is known. The body is a run
//! of items (ADR-022): inline bytes (`0`, a `u32` length, the bytes) or a
//! part named in place of its bytes (`1`, the part's id), which a reader
//! gets inlined (the `parts` module). A snapshot is written to a temp file, then
//! finished: synced and renamed to a finished (not yet adopted) file. One
//! is adopted when its member holds it: renamed to an adopted file, after
//! which the other adopted files and the finished ones before it are
//! removed (a finished one after it is still being installed or offered),
//! and so are the parts no kept file names and nothing holds. The newest
//! adopted file is what a restart restores. A reader checks the digest as
//! it reads: the read that reaches the body's end fails when the bytes
//! differ from what was written. A snapshot that does not finish removes its
//! temp files and the parts it wrote (a part another snapshot has reused
//! stays for the next collection), and opening the directory removes the ones a
//! stopped process left.
//!
//! Two writes of one snapshot may run at once: a member's build of index N
//! and its fetch of a follower's snapshot of N once it leads. Each writes a
//! temp file of its own, and the last to finish replaces the finished file,
//! as a later write replaces one an earlier write left (whose parts may be
//! gone). A reader takes a snapshot's length from the file it opens.
//!
//! A snapshot costs one file sync (when finished) and one directory sync
//! (when adopted), and a sync for each part it writes: a finished file
//! that a crash loses is one the restart would have removed, and an older
//! adopted file a crash keeps is one the restart passes over for the
//! newest. Closing the store (its member stops) refuses every later
//! creation, finish and adoption, and leaves the files of work in flight
//! where they are, so the directory stays as it was for the store opened
//! on it next.

mod parts;
mod sink;
mod source;

use std::collections::{BTreeSet, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use sha2::{Digest, Sha256};
use wf_ports::consensus::log::{ConsensusLogError, SnapshotSink, SnapshotSource, SnapshotStore};

use super::{at, create_durably, number, sync_directory};
use crate::backup::{BackupError, Links};
use crate::unsynced::Unsynced;
use parts::Parts;
use sink::Sink;
use source::{Source, references};

/// 03 since 3 Dec: a replicated node's finished blocks carry cold images
/// (ADR-022), so files from before are refused rather than misread.
const MAGIC: &[u8; 8] = b"WFGSNP03";
const ADOPTED: &str = ".gsnap";
const FINISHED: &str = ".gsnap.done";
const TEMP: &str = ".gsnap.tmp";
/// The magic bytes, the id and the two lengths.
const HEADER_BYTES: u64 = 32;
const DIGEST_BYTES: u64 = 32;
/// Bytes a sink buffers between the caller and the file.
const BUFFER_BYTES: usize = 1024 * 1024;
/// Item tags.
const INLINE: u8 = 0;
const PART: u8 = 1;

fn failed(error: &impl std::fmt::Display) -> ConsensusLogError {
    ConsensusLogError::new(format!("group snapshot: {error}"))
}

fn closed() -> io::Error {
    io::Error::other("the group's snapshot store is closed")
}

fn corrupt(id: u64) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("group snapshot {id} is corrupt"),
    )
}

/// Removes every write's temp file in `directory`; one already gone is
/// fine.
fn remove_temps(directory: &Path) -> io::Result<()> {
    for entry in fs::read_dir(directory).map_err(at(directory))? {
        let path = entry.map_err(at(directory))?.path();
        if !path.to_str().is_some_and(|name| name.ends_with(TEMP)) {
            continue;
        }
        if let Err(error) = fs::remove_file(&path)
            && error.kind() != io::ErrorKind::NotFound
        {
            return Err(at(&path)(error));
        }
    }
    Ok(())
}

/// The directory of a group's snapshots.
#[derive(Clone, Debug)]
pub struct GroupSnapshots {
    directory: PathBuf,
    /// Set once the store is closed; shared with its sinks.
    closed: Arc<AtomicBool>,
    parts: Arc<Parts>,
    /// Numbers each write's temp file.
    writes: Arc<AtomicU64>,
    unsynced: Unsynced,
}

impl GroupSnapshots {
    /// Uses `directory`, creating it and missing parents, and removes temp
    /// and finished files a stopped process left.
    ///
    /// # Errors
    /// The failure, naming the path, when the directory cannot be created,
    /// listed or cleaned.
    pub fn open(directory: &Path) -> io::Result<Self> {
        create_durably(directory)?;
        let snapshots = Self {
            directory: directory.to_path_buf(),
            closed: Arc::new(AtomicBool::new(false)),
            parts: Arc::new(Parts::open(directory.join("parts"))?),
            writes: Arc::new(AtomicU64::new(0)),
            unsynced: Unsynced::default(),
        };
        // A file already gone is fine: a stopped store's last step (a rename
        // under way as it closed) may move it meanwhile.
        for id in snapshots.ids(FINISHED)? {
            let path = snapshots.path(id, FINISHED);
            snapshots.remove(id, FINISHED).map_err(at(&path))?;
        }
        remove_temps(directory)?;
        snapshots.collect()?;
        Ok(snapshots)
    }

    /// Has at most about `unsynced` of each snapshot written wait for the disk.
    #[must_use]
    pub const fn with_unsynced(mut self, unsynced: Unsynced) -> Self {
        self.unsynced = unsynced;
        self
    }

    fn path(&self, id: u64, suffix: &str) -> PathBuf {
        self.directory.join(format!("{id:020}{suffix}"))
    }

    /// The ids of the files with `suffix`, oldest first.
    fn ids(&self, suffix: &str) -> io::Result<Vec<u64>> {
        let mut ids = Vec::new();
        for entry in fs::read_dir(&self.directory).map_err(at(&self.directory))? {
            let name = entry.map_err(at(&self.directory))?.file_name();
            if let Some(id) = name.to_str().and_then(|name| number(name, suffix)) {
                ids.push(id);
            }
        }
        ids.sort_unstable();
        Ok(ids)
    }

    fn remove(&self, id: u64, suffix: &str) -> io::Result<()> {
        match fs::remove_file(self.path(id, suffix)) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
            _ => Ok(()),
        }
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
}

impl GroupSnapshots {
    /// Opens finished snapshot `id`, whether adopted or not, retrying
    /// `ADOPTED` once if `FINISHED` disappears during a concurrent rename
    /// `FINISHED -> ADOPTED`.
    fn open_stored(&self, id: u64) -> io::Result<File> {
        for suffix in [ADOPTED, FINISHED, ADOPTED] {
            match File::open(self.path(id, suffix)) {
                Ok(file) => return Ok(file),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::NotFound,
            "no such group snapshot",
        ))
    }

    fn source(&self, id: u64) -> io::Result<Source> {
        let file = self.open_stored(id)?;
        Source::open(file, id, Arc::clone(&self.parts))
    }

    /// The newest adopted snapshot.
    ///
    /// # Errors
    /// [`BackupError::Io`] when they cannot be listed.
    pub fn adopted(&self) -> Result<Option<u64>, BackupError> {
        let ids = self.ids(ADOPTED);
        let ids =
            ids.map_err(|error| BackupError::Io(format!("the group's snapshots: {error}")))?;
        Ok(ids.last().copied())
    }

    /// Holds the newest adopted snapshot and the parts it names for a backup
    /// of the data directory `data` (ADR-052), whatever the store removes
    /// meanwhile; `None` when there is none.
    ///
    /// # Errors
    /// [`BackupError::Io`] when a file cannot be read or linked.
    pub fn hold(&self, data: &Path) -> Result<Option<(u64, Links)>, BackupError> {
        let mut wanted = self.adopted()?;
        while let Some(id) = wanted {
            let linked = self.linked(id, data);
            // A newer one adopted meanwhile let this one's files go.
            wanted = self.adopted()?;
            if linked.is_ok() || wanted == Some(id) {
                return linked.map(|links| Some((id, links)));
            }
        }
        Ok(None)
    }

    /// Links to adopted snapshot `id` and each part it names.
    fn linked(&self, id: u64, data: &Path) -> Result<Links, BackupError> {
        let mut links = Links::open(data)?;
        let path = self.path(id, ADOPTED);
        links.hold(&path, None)?;
        let named = File::open(&path).and_then(|file| references(&file, id));
        let named: BTreeSet<u64> = named
            .map_err(|error| BackupError::Io(format!("{}: {error}", path.display())))?
            .into_iter()
            .collect();
        for part in named {
            links.hold(&self.parts.path(part, parts::SUFFIX), None)?;
        }
        Ok(links)
    }

    fn sink(&self, id: u64) -> io::Result<Sink> {
        if self.is_closed() {
            return Err(closed());
        }
        let write = self.writes.fetch_add(1, Ordering::Relaxed);
        let temp = self.path(id, &format!(".{write}{TEMP}"));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp)?;
        file.write_all(MAGIC)?;
        file.write_all(&id.to_be_bytes())?;
        file.write_all(&[0; 16])?;
        let mut digest = Sha256::new();
        digest.update(MAGIC);
        digest.update(id.to_be_bytes());
        Ok(Sink {
            id,
            out: Some(BufWriter::with_capacity(BUFFER_BYTES, file)),
            temp,
            finished: self.path(id, FINISHED),
            closed: Arc::clone(&self.closed),
            parts: Arc::clone(&self.parts),
            renamed: false,
            digest,
            stored: 0,
            inlined: 0,
            pending: Vec::new(),
            named: Vec::new(),
            created: Vec::new(),
            staged_parts: Vec::new(),
            unsynced: self.unsynced,
            wrote_part: false,
        })
    }

    /// Deletes the parts no kept snapshot file names and nothing holds.
    fn collect(&self) -> io::Result<()> {
        let (gc, watermark, pinned_before) = self.parts.begin_gc();
        let mut kept = HashSet::new();
        for suffix in [FINISHED, ADOPTED] {
            for id in self.ids(suffix)? {
                let path = self.path(id, suffix);
                let file = match File::open(&path) {
                    Ok(file) => file,
                    // Adopted or removed meanwhile.
                    Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(at(&path)(error)),
                };
                kept.extend(references(&file, id).map_err(at(&path))?);
            }
        }
        let collected = self.parts.collect(watermark, &pinned_before, &kept);
        drop(gc);
        collected
    }

    fn adopt_now(&self, id: u64) -> io::Result<()> {
        if self.is_closed() {
            return Err(closed());
        }
        let adopted = self.path(id, ADOPTED);
        let finished = self.path(id, FINISHED);
        if finished.exists() {
            fs::rename(&finished, &adopted)?;
        } else if !adopted.exists() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "no finished group snapshot to adopt",
            ));
        }
        sync_directory(&self.directory)?;
        for older in self.ids(ADOPTED)? {
            if older != id {
                self.remove(older, ADOPTED)?;
            }
        }
        for older in self.ids(FINISHED)? {
            if older < id {
                self.remove(older, FINISHED)?;
            }
        }
        self.collect()
    }
}

/// The group's snapshot store (ADR-018): the port over these files.
impl SnapshotStore for GroupSnapshots {
    fn create(&self, id: u64) -> Result<Box<dyn SnapshotSink>, ConsensusLogError> {
        let sink = self.sink(id).map_err(|error| failed(&error))?;
        Ok(Box::new(sink))
    }

    fn adopt(&self, id: u64) -> Result<(), ConsensusLogError> {
        self.adopt_now(id).map_err(|error| failed(&error))
    }

    fn newest(&self) -> Result<Option<u64>, ConsensusLogError> {
        sync_directory(&self.directory).map_err(|error| failed(&error))?;
        Ok(self
            .ids(ADOPTED)
            .map_err(|error| failed(&error))?
            .last()
            .copied())
    }

    fn open(&self, id: u64) -> Result<Box<dyn SnapshotSource>, ConsensusLogError> {
        let source = self.source(id).map_err(|error| failed(&error))?;
        Ok(Box::new(source))
    }

    fn open_parted(
        &self,
        id: u64,
        held: &[u64],
    ) -> Result<Option<Box<dyn SnapshotSource>>, ConsensusLogError> {
        let file = self.open_stored(id).map_err(|error| failed(&error))?;
        let source = Source::open_parted(file, id, Arc::clone(&self.parts), held)
            .map_err(|error| failed(&error))?;
        Ok(Some(Box::new(source)))
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }
}
