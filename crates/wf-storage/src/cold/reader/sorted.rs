//! Caller-order forward gap-bridged cold reads (`ColdReader::read_sorted`) for
//! pre-sorted snapshot exports (Wave 11F): zero re-sort allocation when inputs
//! are already ordered by `(file, offset, length)` and exact caller-order
//! delivery even if any entry is out of order.

use std::os::unix::fs::FileExt;

use super::{
    BATCH_MAX_GAP, BATCH_RUN_BYTES, ColdError, ColdReader, Location, ensure_scratch_mut,
    record_end, verify_slice,
};

/// Finds the maximal forward run starting at `locations[0]` in caller order,
/// bridging forward gaps up to [`BATCH_MAX_GAP`] within [`BATCH_RUN_BYTES`]
/// and allowing consecutive identical locations.
fn next_forward_run(locations: &[Location]) -> Result<(usize, u64), ColdError> {
    let first = locations.first().ok_or(ColdError::Corrupt)?;
    let mut end = record_end(first)?;
    let mut prev = *first;
    let mut count = 1_usize;
    while let Some(next) = locations.get(count) {
        if next.file != first.file {
            break;
        }
        if next.offset == prev.offset && next.length == prev.length {
            count = count.saturating_add(1);
            continue;
        }
        let Some(gap) = next.offset.checked_sub(end) else {
            break;
        };
        let next_end = record_end(next)?;
        let span = next_end.saturating_sub(first.offset);
        if gap > BATCH_MAX_GAP || span > BATCH_RUN_BYTES {
            break;
        }
        end = next_end;
        prev = *next;
        count = count.saturating_add(1);
    }
    Ok((count, end))
}

fn dispatch_forward_run(
    buffer: &[u8],
    base_offset: u64,
    run: &[Location],
    each: &mut impl FnMut(&[u8]),
) -> Result<(), ColdError> {
    let mut last: Option<(u64, u32, &[u8])> = None;
    for &loc in run {
        if let Some((off, len, image)) = last
            && off == loc.offset
            && len == loc.length
        {
            each(image);
            continue;
        }
        let rel = loc
            .offset
            .checked_sub(base_offset)
            .and_then(|delta| usize::try_from(delta).ok())
            .ok_or(ColdError::Corrupt)?;
        let tail = buffer.get(rel..).ok_or(ColdError::Corrupt)?;
        let image = verify_slice(tail, loc.length)?;
        each(image);
        last = Some((loc.offset, loc.length, image));
    }
    Ok(())
}

impl ColdReader {
    /// Reads `locations` in exact caller order without re-sorting, coalescing
    /// forward runs in the same file (bridging gaps up to 32 KiB within 1 MiB
    /// `pread` spans) through this reader's local handle cache and reusable
    /// scratch buffer.
    ///
    /// # Errors
    /// Returns the first I/O or CRC/length corruption error encountered.
    pub fn read_sorted(
        &mut self,
        locations: &[Location],
        mut each: impl FnMut(&[u8]),
    ) -> Result<(), ColdError> {
        if locations.is_empty() {
            return Ok(());
        }
        if let [single] = locations {
            return self.read_with(*single, each);
        }
        let result = self.read_forward_runs(locations, &mut each);
        self.trim_scratch();
        result
    }

    fn read_forward_runs(
        &mut self,
        mut rest: &[Location],
        each: &mut impl FnMut(&[u8]),
    ) -> Result<(), ColdError> {
        while let Some(first) = rest.first() {
            let (count, end) = next_forward_run(rest)?;
            let (run, after) = rest.split_at_checked(count).ok_or(ColdError::Corrupt)?;
            if count == 1 {
                self.read_with(*first, &mut *each)?;
            } else {
                let span = end
                    .checked_sub(first.offset)
                    .and_then(|len| usize::try_from(len).ok())
                    .ok_or(ColdError::Corrupt)?;
                let file = self.file(first.file)?;
                let buf = ensure_scratch_mut(&mut self.scratch, span)?;
                file.read_exact_at(buf, first.offset)?;
                dispatch_forward_run(buf, first.offset, run, each)?;
            }
            rest = after;
        }
        Ok(())
    }
}
