//! A group's snapshot parts (ADR-022): immutable files a snapshot names in
//! place of their bytes, so later snapshots name them again instead of
//! writing them.
//!
//! A part is `parts/<id>.part`: the magic bytes, its length, the CRC32 of
//! its bytes, then the bytes. It is written to a temp file, synced and
//! renamed into place; the directory is synced before a snapshot naming it
//! is finished. Ids only grow: opening starts above every part there. A
//! part is deleted once no kept snapshot names it and no sink or reader
//! holds it; one an unfinished snapshot wrote goes with it, unless another
//! snapshot reused it.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, ErrorKind, IoSlice, Read, Write};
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

/// A staged snapshot part written to its temp file and awaiting sync + rename
/// when its owning snapshot finishes.
pub(super) struct StagedPart {
    pub(super) id: u64,
    file: File,
}

/// The parts in use.
#[derive(Debug, Default)]
struct Holds {
    /// Parts sinks and readers hold, with how many hold each.
    counts: HashMap<u64, usize>,
    /// Parts another snapshot has reused: that snapshot may finish and be
    /// adopted before the writer is dropped, so only a collection removes it.
    shared: HashSet<u64>,
}

/// The parts directory, the next id and the parts in use.
#[derive(Debug)]
pub(super) struct Parts {
    directory: PathBuf,
    dir_ready: AtomicBool,
    next: AtomicU64,
    held: Mutex<Holds>,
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

fn release_locked(held: &mut Holds, ids: &[u64]) {
    for id in ids {
        let Some(count) = held.counts.get_mut(id) else {
            continue;
        };
        *count = count.saturating_sub(1);
        if *count == 0 {
            held.counts.remove(id);
        }
    }
}

/// Removes `path`; one already gone is fine.
fn remove_gone_or(path: &std::path::Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

fn write_vectored_all(file: &mut File, header: &[u8; 20], bytes: &[u8]) -> io::Result<()> {
    let mut slices = [IoSlice::new(header), IoSlice::new(bytes)];
    let mut rest = slices.as_mut_slice();
    while !rest.is_empty() {
        match file.write_vectored(rest) {
            Ok(0) => return Err(ErrorKind::WriteZero.into()),
            Ok(wrote) => IoSlice::advance_slices(&mut rest, wrote),
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

impl Parts {
    /// The parts in `directory`, which need not exist yet; removes temp
    /// parts a stopped process left.
    pub(super) fn open(directory: PathBuf) -> io::Result<Self> {
        let parts = Self {
            directory,
            dir_ready: AtomicBool::new(false),
            next: AtomicU64::new(0),
            held: Mutex::new(Holds::default()),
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
        parts.next.store(next, Ordering::Release);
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

    fn ensure_dir(&self) -> io::Result<()> {
        if !self.dir_ready.load(Ordering::Acquire) {
            create_durably(&self.directory)?;
            self.dir_ready.store(true, Ordering::Release);
        }
        Ok(())
    }

    /// Writes `bytes` to a new temp part file without syncing yet, holding its
    /// id until released; call [`Self::commit_staged`] before finishing the
    /// snapshot so all parts sync together without stalling shard exports.
    pub(super) fn stage(&self, bytes: &[u8]) -> io::Result<StagedPart> {
        self.ensure_dir()?;
        let id = {
            let mut held = lock(&self.held);
            let id = self.next.fetch_add(1, Ordering::AcqRel);
            let count = held.counts.entry(id).or_default();
            *count = count.saturating_add(1);
            id
        };
        match self.stage_as(id, bytes) {
            Ok(file) => Ok(StagedPart { id, file }),
            Err(error) => {
                let _removed = remove_gone_or(&self.path(id, TEMP));
                self.release(&[id]);
                Err(error)
            }
        }
    }

    fn stage_as(&self, id: u64, bytes: &[u8]) -> io::Result<File> {
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(self.path(id, TEMP))?;
        let len = u64::try_from(bytes.len()).map_err(io::Error::other)?;
        let [l0, l1, l2, l3, l4, l5, l6, l7] = len.to_be_bytes();
        let [c0, c1, c2, c3] = crc32fast::hash(bytes).to_be_bytes();
        let header = [
            MAGIC[0], MAGIC[1], MAGIC[2], MAGIC[3], MAGIC[4], MAGIC[5], MAGIC[6], MAGIC[7], l0, l1,
            l2, l3, l4, l5, l6, l7, c0, c1, c2, c3,
        ];
        write_vectored_all(&mut file, &header, bytes)?;
        Ok(file)
    }

    /// Syncs every staged part file and renames each `.part.tmp` into place
    /// once `closed` is still false. A commit that fails removes the temp
    /// files it did not rename, unless the store closed: those are left to
    /// the store opened next, as [`Self::discard_staged`] leaves them.
    pub(super) fn commit_staged(
        &self,
        staged: Vec<StagedPart>,
        closed: &AtomicBool,
    ) -> io::Result<()> {
        if staged.is_empty() {
            return Ok(());
        }
        let ids: Vec<u64> = staged.iter().map(|part| part.id).collect();
        let committed = self.sync_and_rename(staged, &ids, closed);
        if committed.is_err() && !closed.load(Ordering::Acquire) {
            for id in ids {
                // One renamed already is a part now: nothing named it, so
                // the next collection takes it.
                let _removed = remove_gone_or(&self.path(id, TEMP));
            }
        }
        committed
    }

    fn sync_and_rename(
        &self,
        staged: Vec<StagedPart>,
        ids: &[u64],
        closed: &AtomicBool,
    ) -> io::Result<()> {
        for part in staged {
            part.file.sync_data()?;
        }
        if closed.load(Ordering::Acquire) {
            return Err(io::Error::other("the group's snapshot store is closed"));
        }
        for id in ids {
            fs::rename(self.path(*id, TEMP), self.path(*id, SUFFIX))?;
        }
        Ok(())
    }

    /// Drops and removes staged temp files from an aborted snapshot unless the
    /// store is already closed.
    pub(super) fn discard_staged(&self, staged: Vec<StagedPart>, closed: &AtomicBool) {
        let keep_files = closed.load(Ordering::Acquire);
        for part in staged {
            let id = part.id;
            drop(part.file);
            if !keep_files {
                let _removed = remove_gone_or(&self.path(id, TEMP));
            }
        }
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
        for &id in ids {
            let count = held.counts.entry(id).or_default();
            *count = count.saturating_add(1);
        }
    }

    /// Marks `id` as reused by another snapshot while that snapshot holds it.
    pub(super) fn mark_shared(&self, id: u64) {
        lock(&self.held).shared.insert(id);
    }

    /// Counts one holder fewer of each of `ids`.
    pub(super) fn release(&self, ids: &[u64]) {
        release_locked(&mut lock(&self.held), ids);
    }

    /// Releases `ids` and deletes unshared `created` parts with no remaining
    /// holders so a failed snapshot does not leak orphan `.part` files.
    pub(super) fn release_removing(&self, ids: &[u64], created: &[u64]) {
        let mut held = lock(&self.held);
        release_locked(&mut held, ids);
        for id in created {
            if !held.counts.contains_key(id) && !held.shared.contains(id) {
                let _removed = remove_gone_or(&self.path(*id, SUFFIX));
            }
        }
    }

    /// Captures the part-id watermark and held parts before GC scans snapshots.
    pub(super) fn gc_watermark(&self) -> (u64, HashSet<u64>) {
        let held = lock(&self.held);
        let watermark = self.next.load(Ordering::Acquire);
        (watermark, held.counts.keys().copied().collect())
    }

    /// Deletes every part below `watermark` neither `kept` names nor held
    /// before or during collection.
    pub(super) fn collect(
        &self,
        watermark: u64,
        pinned_before: &HashSet<u64>,
        kept: &HashSet<u64>,
    ) -> io::Result<()> {
        let listed = self.listed()?;
        let mut held = lock(&self.held);
        let Holds { counts, shared } = &mut *held;
        let alive = |id: u64| {
            id >= watermark
                || pinned_before.contains(&id)
                || kept.contains(&id)
                || counts.contains_key(&id)
        };
        for (id, temp) in listed {
            if !temp && !alive(id) {
                remove_gone_or(&self.path(id, SUFFIX))?;
            }
        }
        shared.retain(|&id| alive(id));
        Ok(())
    }
}
