//! Per-shard lock-free cold file reader and gap-tolerant coalesced batch reads
//! (ADR-016).

use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::{ColdError, ColdStore, HEADER_BYTES, Location};

mod files;
mod sorted;
#[cfg(test)]
mod tests;

/// Largest single-record `pread` issued directly without a split header read.
const SINGLE_READ_MAX: usize = 4 * 1024 * 1024;
/// Maximum scratch buffer retained between calls on a [`ColdReader`] (matches
/// [`BATCH_RUN_BYTES`] so consecutive coalesced batch scans reuse one buffer
/// without repeated `mmap`/`munmap` and zero-fill).
const SCRATCH_RETAIN_MAX: usize = 1024 * 1024;
/// Maximum sorted-index scratch entries retained between batch calls.
const SORTED_RETAIN_MAX: usize = 4096;
/// Maximum coalesced span for one batch `pread` (1 MiB).
const BATCH_RUN_BYTES: u64 = 1024 * 1024;
/// Maximum inter-record gap bridged into one coalesced `pread` (32 KiB).
const BATCH_MAX_GAP: u64 = 32 * 1024;

/// Verifies the 8-byte header + CRC32 at the front of `slice` and returns the
/// borrowed image bytes.
fn verify_slice(slice: &[u8], expected_length: u32) -> Result<&[u8], ColdError> {
    let (header, rest) = slice.split_first_chunk::<8>().ok_or(ColdError::Corrupt)?;
    let [l0, l1, l2, l3, c0, c1, c2, c3] = *header;
    if u32::from_be_bytes([l0, l1, l2, l3]) != expected_length {
        return Err(ColdError::Corrupt);
    }
    let length = usize::try_from(expected_length).map_err(|_| ColdError::Corrupt)?;
    let image = rest.get(..length).ok_or(ColdError::Corrupt)?;
    if crc32fast::hash(image) != u32::from_be_bytes([c0, c1, c2, c3]) {
        return Err(ColdError::Corrupt);
    }
    Ok(image)
}

fn record_end(location: &Location) -> Result<u64, ColdError> {
    location
        .offset
        .checked_add(HEADER_BYTES)
        .and_then(|start| start.checked_add(u64::from(location.length)))
        .ok_or(ColdError::Corrupt)
}

fn ensure_scratch_mut(scratch: &mut Vec<u8>, len: usize) -> Result<&mut [u8], ColdError> {
    if scratch.len() < len {
        scratch.resize(len, 0);
    }
    scratch.get_mut(..len).ok_or(ColdError::Corrupt)
}

fn read_single_into(
    reader: &File,
    location: Location,
    scratch: &mut Vec<u8>,
) -> Result<usize, ColdError> {
    let length = usize::try_from(location.length).map_err(|_| ColdError::Corrupt)?;
    if length <= SINGLE_READ_MAX {
        let total = usize::try_from(HEADER_BYTES)
            .ok()
            .and_then(|header| header.checked_add(length))
            .ok_or(ColdError::Corrupt)?;
        let buf = ensure_scratch_mut(scratch, total)?;
        match reader.read_exact_at(buf, location.offset) {
            Ok(()) => return Ok(total),
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {}
            Err(error) => return Err(ColdError::Io(error)),
        }
    }
    let mut header = [0_u8; 8];
    reader.read_exact_at(&mut header, location.offset)?;
    let [l0, l1, l2, l3, ..] = header;
    if u32::from_be_bytes([l0, l1, l2, l3]) != location.length {
        return Err(ColdError::Corrupt);
    }
    let total = usize::try_from(HEADER_BYTES)
        .ok()
        .and_then(|h| h.checked_add(length))
        .ok_or(ColdError::Corrupt)?;
    let buf = ensure_scratch_mut(scratch, total)?;
    if let Some(prefix) = buf.get_mut(..8) {
        prefix.copy_from_slice(&header);
    }
    let start = location
        .offset
        .checked_add(HEADER_BYTES)
        .ok_or(ColdError::Corrupt)?;
    let body = buf.get_mut(8..total).ok_or(ColdError::Corrupt)?;
    reader.read_exact_at(body, start)?;
    Ok(total)
}

/// Reads one record into a fresh `Vec<u8>`, used by [`ColdStore::read`].
/// Reads the 8-byte header separately so the payload goes straight into the
/// returned buffer with no `drain(..8)` memmove.
pub(super) fn read_owned(reader: &File, location: Location) -> Result<Vec<u8>, ColdError> {
    let mut header = [0_u8; 8];
    reader.read_exact_at(&mut header, location.offset)?;
    let [l0, l1, l2, l3, c0, c1, c2, c3] = header;
    if u32::from_be_bytes([l0, l1, l2, l3]) != location.length {
        return Err(ColdError::Corrupt);
    }
    let payload_len = usize::try_from(location.length).map_err(|_| ColdError::Corrupt)?;
    let start = location
        .offset
        .checked_add(HEADER_BYTES)
        .ok_or(ColdError::Corrupt)?;
    let mut payload = vec![0_u8; payload_len];
    if !payload.is_empty() {
        reader.read_exact_at(&mut payload, start)?;
    }
    if crc32fast::hash(&payload) != u32::from_be_bytes([c0, c1, c2, c3]) {
        return Err(ColdError::Corrupt);
    }
    Ok(payload)
}

/// Finds the maximal gap-tolerant coalesced run starting at `sorted[0]`.
fn next_batch_run(sorted: &[(usize, Location)]) -> Result<(usize, u64), ColdError> {
    let (_, first) = sorted.first().ok_or(ColdError::Corrupt)?;
    let mut end = record_end(first)?;
    let mut count = 1_usize;
    while let Some((_, next)) = sorted.get(count) {
        if next.file != first.file {
            break;
        }
        let next_end = record_end(next)?;
        let gap = next.offset.saturating_sub(end);
        let new_end = end.max(next_end);
        let span = new_end.saturating_sub(first.offset);
        if gap > BATCH_MAX_GAP || span > BATCH_RUN_BYTES {
            break;
        }
        end = new_end;
        count = count.saturating_add(1);
    }
    Ok((count, end))
}

/// Thread-local / shard-local handle to [`ColdStore`] with a local open-file
/// cache (no shared lock or atomic refcount bouncing on hot hits) and a
/// reusable read buffer (zero allocations and zero `drain(..8)` copies).
pub struct ColdReader {
    store: Arc<ColdStore>,
    files: HashMap<u64, Arc<File>>,
    file_order: VecDeque<u64>,
    epoch: u64,
    scratch: Vec<u8>,
    sorted: Vec<(usize, Location)>,
}

impl ColdReader {
    /// Creates a new local reader bound to `store`.
    #[must_use]
    pub fn new(store: Arc<ColdStore>) -> Self {
        let epoch = store.delete_epoch();
        Self {
            store,
            files: HashMap::new(),
            file_order: VecDeque::new(),
            epoch,
            scratch: Vec::new(),
            sorted: Vec::new(),
        }
    }

    /// Releases retained scratch buffers (called during idle/snapshot pruning).
    pub fn clear_scratch(&mut self) {
        self.scratch = Vec::new();
        self.sorted = Vec::new();
    }

    fn trim_scratch(&mut self) {
        if self.scratch.capacity() > SCRATCH_RETAIN_MAX {
            self.scratch = Vec::new();
        }
    }

    fn take_sorted(&mut self, locations: &[Location]) -> Vec<(usize, Location)> {
        let mut sorted = std::mem::take(&mut self.sorted);
        sorted.clear();
        sorted.extend(locations.iter().copied().enumerate());
        sorted.sort_unstable_by_key(|(_, loc)| (loc.file, loc.offset, loc.length));
        sorted
    }

    fn restore_sorted(&mut self, mut sorted: Vec<(usize, Location)>) {
        sorted.clear();
        if sorted.capacity() <= SORTED_RETAIN_MAX {
            self.sorted = sorted;
        }
    }

    /// Reads the image at `location` into the reused scratch buffer, verifies
    /// its length and CRC32, and passes the borrowed slice to `visit`.
    ///
    /// # Errors
    /// As [`ColdStore::read`].
    pub fn read_with<R>(
        &mut self,
        location: Location,
        visit: impl FnOnce(&[u8]) -> R,
    ) -> Result<R, ColdError> {
        let file = self.file(location.file)?;
        let total = read_single_into(&file, location, &mut self.scratch)?;
        let raw = self.scratch.get(..total).ok_or(ColdError::Corrupt)?;
        let image = verify_slice(raw, location.length)?;
        let out = visit(image);
        self.trim_scratch();
        Ok(out)
    }

    /// Reads many `locations` sorted by `(file, offset)` with gap-tolerant
    /// coalesced `pread`s (up to 1 MiB spans, bridging gaps up to 32 KiB) and
    /// deduplicated identical locations, invoking `each(original_index, image)`
    /// for each valid record.
    ///
    /// # Errors
    /// Returns the first I/O or corruption error encountered.
    pub fn read_batch(
        &mut self,
        locations: &[Location],
        mut each: impl FnMut(usize, &[u8]),
    ) -> Result<(), ColdError> {
        if locations.is_empty() {
            return Ok(());
        }
        if let [single] = locations {
            return self.read_with(*single, |image| each(0, image));
        }
        let sorted = self.take_sorted(locations);
        let result = self.read_sorted_batch(&sorted, &mut each);
        self.restore_sorted(sorted);
        self.trim_scratch();
        result
    }

    fn read_sorted_batch(
        &mut self,
        mut rest: &[(usize, Location)],
        each: &mut impl FnMut(usize, &[u8]),
    ) -> Result<(), ColdError> {
        while let Some((_, first)) = rest.first() {
            let (count, end) = next_batch_run(rest)?;
            let span = end
                .checked_sub(first.offset)
                .and_then(|len| usize::try_from(len).ok())
                .ok_or(ColdError::Corrupt)?;
            let file = self.file(first.file)?;
            let buf = ensure_scratch_mut(&mut self.scratch, span)?;
            file.read_exact_at(buf, first.offset)?;
            let (run, after) = rest.split_at_checked(count).ok_or(ColdError::Corrupt)?;
            dispatch_run(buf, first.offset, run, each)?;
            rest = after;
        }
        Ok(())
    }

    /// Same as [`Self::read_batch`], but skips individual unreadable/corrupt
    /// records cleanly (matching best-effort scan semantics) instead of
    /// aborting the whole batch.
    pub fn read_batch_best_effort(
        &mut self,
        locations: &[Location],
        mut each: impl FnMut(usize, &[u8]),
    ) {
        if locations.is_empty() {
            return;
        }
        if let [single] = locations {
            drop(self.read_with(*single, |image| each(0, image)));
            return;
        }
        let sorted = self.take_sorted(locations);
        let mut rest = sorted.as_slice();
        while let Some((_, first)) = rest.first() {
            let Ok((count, end)) = next_batch_run(rest) else {
                break;
            };
            let Some((run, after)) = rest.split_at_checked(count) else {
                break;
            };
            rest = after;
            let Some(span) = end
                .checked_sub(first.offset)
                .and_then(|len| usize::try_from(len).ok())
            else {
                continue;
            };
            let Ok(file) = self.file(first.file) else {
                continue;
            };
            let Ok(buf) = ensure_scratch_mut(&mut self.scratch, span) else {
                continue;
            };
            if file.read_exact_at(buf, first.offset).is_err() {
                self.fallback_read_run(run, &mut each);
                continue;
            }
            dispatch_run_best_effort(buf, first.offset, run, &mut each);
        }
        self.restore_sorted(sorted);
        self.trim_scratch();
    }

    fn fallback_read_run(
        &mut self,
        run: &[(usize, Location)],
        each: &mut impl FnMut(usize, &[u8]),
    ) {
        for &(orig_idx, loc) in run {
            drop(self.read_with(loc, |image| each(orig_idx, image)));
        }
    }
}

fn dispatch_run(
    buffer: &[u8],
    base_offset: u64,
    run: &[(usize, Location)],
    each: &mut impl FnMut(usize, &[u8]),
) -> Result<(), ColdError> {
    let mut last: Option<(u64, u32, &[u8])> = None;
    for &(orig_idx, loc) in run {
        if let Some((off, len, image)) = last
            && off == loc.offset
            && len == loc.length
        {
            each(orig_idx, image);
            continue;
        }
        let rel = loc
            .offset
            .checked_sub(base_offset)
            .and_then(|delta| usize::try_from(delta).ok())
            .ok_or(ColdError::Corrupt)?;
        let tail = buffer.get(rel..).ok_or(ColdError::Corrupt)?;
        let image = verify_slice(tail, loc.length)?;
        each(orig_idx, image);
        last = Some((loc.offset, loc.length, image));
    }
    Ok(())
}

fn dispatch_run_best_effort(
    buffer: &[u8],
    base_offset: u64,
    run: &[(usize, Location)],
    each: &mut impl FnMut(usize, &[u8]),
) {
    let mut last: Option<(u64, u32, &[u8])> = None;
    for &(orig_idx, loc) in run {
        if let Some((off, len, image)) = last
            && off == loc.offset
            && len == loc.length
        {
            each(orig_idx, image);
            continue;
        }
        let Some(rel) = loc
            .offset
            .checked_sub(base_offset)
            .and_then(|delta| usize::try_from(delta).ok())
        else {
            continue;
        };
        let Some(tail) = buffer.get(rel..) else {
            continue;
        };
        if let Ok(image) = verify_slice(tail, loc.length) {
            each(orig_idx, image);
            last = Some((loc.offset, loc.length, image));
        }
    }
}

impl ColdStore {
    pub(super) fn delete_epoch(&self) -> u64 {
        self.delete_epoch.load(Ordering::Acquire)
    }

    /// Creates a shard-/thread-local [`ColdReader`] sharing this store's files.
    #[must_use]
    pub fn reader_handle(self: &Arc<Self>) -> ColdReader {
        ColdReader::new(Arc::clone(self))
    }
}
