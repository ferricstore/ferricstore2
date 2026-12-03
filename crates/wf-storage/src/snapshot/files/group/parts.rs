//! A group's snapshot parts (ADR-022): immutable files a snapshot names in
//! place of their bytes, so later snapshots name them again instead of
//! writing them.
//!
//! A part is `parts/<id>.part`: the magic bytes, its length, the CRC32 of
//! its bytes, then the bytes. It is written to a temp file, synced and
//! renamed into place; the directory is synced before a snapshot naming it
//! is finished. Ids only grow: opening starts above every part there. A
//! part is deleted once no kept snapshot names it and no sink or reader
//! holds it.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read, Write};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

use super::super::{at, create_durably, number, sync_directory};

/// 02 since 3 Dec, with the snapshot files' 03.
const MAGIC: &[u8; 8] = b"WFGPRT02";
const SUFFIX: &str = ".part";
const TEMP: &str = ".part.tmp";
/// The magic bytes, the length and the CRC32.
pub(super) const HEADER_BYTES: u64 = 20;
const BUFFER_BYTES: usize = 1024 * 1024;

/// The parts directory, the next id and the parts in use.
#[derive(Debug)]
pub(super) struct Parts {
    directory: PathBuf,
    next: AtomicU64,
    /// Parts sinks and readers hold, with how many hold each.
    held: Mutex<HashMap<u64, usize>>,
}

/// A part being read, its CRC checked at its end.
pub(super) struct PartReader {
    input: BufReader<io::Take<File>>,
    left: u64,
    crc: crc32fast::Hasher,
    expected: u32,
}

impl PartReader {
    /// Its bytes not read yet.
    pub(super) const fn left(&self) -> u64 {
        self.left
    }

    /// Reads into `buffer`; `Ok(0)` once the part's bytes are all read and
    /// checked.
    pub(super) fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.left == 0 {
            let crc = std::mem::take(&mut self.crc).finalize();
            return if crc == self.expected {
                Ok(0)
            } else {
                Err(corrupt())
            };
        }
        let read = self.input.read(buffer)?;
        if read == 0 {
            return Err(corrupt());
        }
        self.crc.update(buffer.get(..read).unwrap_or_default());
        self.left = self
            .left
            .saturating_sub(u64::try_from(read).map_err(io::Error::other)?);
        Ok(read)
    }
}

fn corrupt() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "group snapshot part is corrupt")
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Removes `path`; one already gone is fine.
fn remove_gone_or(path: &std::path::Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

impl Parts {
    /// The parts in `directory`, which need not exist yet; removes temp
    /// parts a stopped process left.
    pub(super) fn open(directory: PathBuf) -> io::Result<Self> {
        let parts = Self {
            directory,
            next: AtomicU64::new(0),
            held: Mutex::new(HashMap::new()),
        };
        // A stopping store's write may still rename its temp file (its
        // stop waits for snapshot work only so long): one already gone is
        // fine, and its id is not given out again, so a late rename lands
        // on no part written here.
        let mut next = 0_u64;
        for (id, temp) in parts.listed()? {
            next = next.max(id.saturating_add(1));
            if temp {
                let path = parts.path(id, TEMP);
                remove_gone_or(&path).map_err(at(&path))?;
            }
        }
        parts.next.store(next, Ordering::Relaxed);
        Ok(parts)
    }

    fn path(&self, id: u64, suffix: &str) -> PathBuf {
        self.directory.join(format!("{id:020}{suffix}"))
    }

    /// Every part file, with whether it is a temp file.
    fn listed(&self) -> io::Result<Vec<(u64, bool)>> {
        let entries = match fs::read_dir(&self.directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(at(&self.directory)(error)),
        };
        let mut found = Vec::new();
        for entry in entries {
            let name = entry.map_err(at(&self.directory))?.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            if let Some(id) = number(name, TEMP) {
                found.push((id, true));
            } else if let Some(id) = number(name, SUFFIX) {
                found.push((id, false));
            }
        }
        Ok(found)
    }

    /// Writes `bytes` as a new part, held by the caller until released;
    /// returns its id. Refused once `closed` is set: a store opened after
    /// this one closed may already have given out the same id.
    pub(super) fn write(&self, bytes: &[u8], closed: &AtomicBool) -> io::Result<u64> {
        create_durably(&self.directory)?;
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        self.hold(&[id]);
        let written = self.write_as(id, bytes, closed);
        if written.is_err() {
            self.release(&[id]);
        }
        written.map(|()| id)
    }

    fn write_as(&self, id: u64, bytes: &[u8], closed: &AtomicBool) -> io::Result<()> {
        let temp = self.path(id, TEMP);
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temp)?;
        file.write_all(MAGIC)?;
        file.write_all(
            &u64::try_from(bytes.len())
                .map_err(io::Error::other)?
                .to_be_bytes(),
        )?;
        file.write_all(&crc32fast::hash(bytes).to_be_bytes())?;
        file.write_all(bytes)?;
        file.sync_data()?;
        drop(file);
        if closed.load(Ordering::Acquire) {
            return Err(io::Error::other("the group's snapshot store is closed"));
        }
        fs::rename(&temp, self.path(id, SUFFIX))
    }

    /// Makes the names of new parts durable.
    pub(super) fn sync(&self) -> io::Result<()> {
        sync_directory(&self.directory)
    }

    fn header(&self, id: u64) -> io::Result<Option<(File, u64, u32)>> {
        let file = match File::open(self.path(id, SUFFIX)) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let mut header = [0; 20];
        file.read_exact_at(&mut header, 0)?;
        let (magic, rest) = header.split_first_chunk::<8>().ok_or_else(corrupt)?;
        let (length, crc) = rest.split_first_chunk::<8>().ok_or_else(corrupt)?;
        let crc = <[u8; 4]>::try_from(crc).map_err(|_| corrupt())?;
        let length = u64::from_be_bytes(*length);
        let whole = HEADER_BYTES.checked_add(length);
        if magic != MAGIC || whole != Some(file.metadata()?.len()) {
            return Err(corrupt());
        }
        Ok(Some((file, length, u32::from_be_bytes(crc))))
    }

    /// The length of part `id`, or `None` when it is not kept.
    pub(super) fn length(&self, id: u64) -> io::Result<Option<u64>> {
        Ok(self.header(id)?.map(|(_, length, _)| length))
    }

    /// Opens part `id` for reading.
    pub(super) fn reader(&self, id: u64) -> io::Result<PartReader> {
        let (mut file, length, expected) = self
            .header(id)?
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no such snapshot part"))?;
        io::Seek::seek(&mut file, io::SeekFrom::Start(HEADER_BYTES))?;
        Ok(PartReader {
            input: BufReader::with_capacity(BUFFER_BYTES, file.take(length)),
            left: length,
            crc: crc32fast::Hasher::new(),
            expected,
        })
    }

    /// Counts one more holder of each of `ids`.
    pub(super) fn hold(&self, ids: &[u64]) {
        let mut held = lock(&self.held);
        for id in ids {
            let count = held.entry(*id).or_default();
            *count = count.saturating_add(1);
        }
    }

    /// Counts one holder fewer of each of `ids`.
    pub(super) fn release(&self, ids: &[u64]) {
        let mut held = lock(&self.held);
        for id in ids {
            let left = held.get(id).map_or(0, |count| count.saturating_sub(1));
            if left == 0 {
                held.remove(id);
            } else {
                held.insert(*id, left);
            }
        }
    }

    /// Deletes every part neither `kept` names nor anyone holds.
    pub(super) fn collect(&self, kept: &HashSet<u64>) -> io::Result<()> {
        let listed = self.listed()?;
        let held = lock(&self.held);
        for (id, temp) in listed {
            if temp || kept.contains(&id) || held.contains_key(&id) {
                continue;
            }
            match fs::remove_file(self.path(id, SUFFIX)) {
                Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
                _ => {}
            }
        }
        Ok(())
    }
}
