//! Many images read at once (ADR-022): a snapshot copies the images of the
//! finished Flows made since the last one, mostly written one after
//! another, so each run of adjacent records is one read instead of two
//! for every record.

use std::os::unix::fs::FileExt;

use super::{ColdError, ColdStore, HEADER_BYTES, Location};

/// The most bytes one read takes.
const RUN_BYTES: u64 = 1024 * 1024;
/// Maximum forward gap bridged into one coalesced read (32 KiB).
const MAX_GAP: u64 = 32 * 1024;

/// Where the record at `location` ends.
fn record_end(location: &Location) -> Result<u64, ColdError> {
    location
        .offset
        .checked_add(HEADER_BYTES)
        .and_then(|start| start.checked_add(u64::from(location.length)))
        .ok_or(ColdError::Corrupt)
}

/// The verified image of the record at the front of `bytes`.
fn image<'a>(bytes: &'a [u8], location: &Location) -> Result<&'a [u8], ColdError> {
    let (length, rest) = bytes.split_first_chunk::<4>().ok_or(ColdError::Corrupt)?;
    let (checksum, rest) = rest.split_first_chunk::<4>().ok_or(ColdError::Corrupt)?;
    if u32::from_be_bytes(*length) != location.length {
        return Err(ColdError::Corrupt);
    }
    let length = usize::try_from(location.length).map_err(|_| ColdError::Corrupt)?;
    let image = rest.get(..length).ok_or(ColdError::Corrupt)?;
    if crc32fast::hash(image) != u32::from_be_bytes(*checksum) {
        return Err(ColdError::Corrupt);
    }
    Ok(image)
}

/// How many of `locations`, from `first` on, follow in forward order within
/// [`RUN_BYTES`] (bridging forward gaps up to [`MAX_GAP`]), and where the last
/// ends.
fn run(locations: &[Location], first: &Location) -> Result<(usize, u64), ColdError> {
    let mut end = record_end(first)?;
    let mut prev = *first;
    let mut count: usize = 1;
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
        if gap > MAX_GAP || next_end.saturating_sub(first.offset) > RUN_BYTES {
            break;
        }
        end = next_end;
        prev = *next;
        count = count.saturating_add(1);
    }
    Ok((count, end))
}

fn dispatch_run(
    buffer: &[u8],
    base_offset: u64,
    run: &[Location],
    each: &mut impl FnMut(&[u8]),
) -> Result<(), ColdError> {
    let mut last: Option<(u64, u32, &[u8])> = None;
    for location in run {
        if let Some((off, len, found)) = last
            && off == location.offset
            && len == location.length
        {
            each(found);
            continue;
        }
        let rel = location
            .offset
            .checked_sub(base_offset)
            .and_then(|delta| usize::try_from(delta).ok())
            .ok_or(ColdError::Corrupt)?;
        let slice = buffer.get(rel..).ok_or(ColdError::Corrupt)?;
        let found = image(slice, location)?;
        each(found);
        last = Some((location.offset, location.length, found));
    }
    Ok(())
}

impl ColdStore {
    /// Calls `each` with the image at each of `locations`, in their order,
    /// reading each forward run of records in a file (bridging gaps up to
    /// 32 KiB within one mebibyte) at once; each image is checked as
    /// [`Self::read`] checks one.
    ///
    /// # Errors
    /// As [`Self::read`]; images before the failing one were handed over.
    pub fn read_each(
        &self,
        locations: &[Location],
        each: impl FnMut(&[u8]),
    ) -> Result<(), ColdError> {
        let mut buffer = Vec::new();
        self.read_each_into(locations, &mut buffer, each)
    }

    /// Like [`Self::read_each`], reusing `buffer` across calls and caching the
    /// last opened cold file reader across consecutive runs in the same file.
    ///
    /// # Errors
    /// As [`Self::read`]; images before the failing one were handed over.
    pub fn read_each_into(
        &self,
        locations: &[Location],
        buffer: &mut Vec<u8>,
        mut each: impl FnMut(&[u8]),
    ) -> Result<(), ColdError> {
        let mut cached_reader: Option<(u64, std::sync::Arc<std::fs::File>)> = None;
        let mut rest = locations;
        while let Some(first) = rest.first() {
            let (count, end) = run(rest, first)?;
            let length = end
                .checked_sub(first.offset)
                .and_then(|length| usize::try_from(length).ok())
                .ok_or(ColdError::Corrupt)?;
            buffer.resize(length, 0);
            let file = match &cached_reader {
                Some((id, file)) if *id == first.file => std::sync::Arc::clone(file),
                _ => {
                    let opened = self.reader(first.file)?;
                    cached_reader = Some((first.file, std::sync::Arc::clone(&opened)));
                    opened
                }
            };
            file.read_exact_at(buffer, first.offset)?;
            let (run, after) = rest.split_at_checked(count).ok_or(ColdError::Corrupt)?;
            dispatch_run(buffer, first.offset, run, &mut each)?;
            rest = after;
        }
        Ok(())
    }
}
