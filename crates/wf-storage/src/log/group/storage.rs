//! Numbered segment files for the group log.
//!
//! [`DirectoryStorage`] stores `{number:020}.wfgl`, syncing its directory on
//! creation/removal and pre-zeroing ahead of appends (ADR-027).

use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, ErrorKind, IoSlice, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

const SUFFIX: &str = ".wfgl";
const DIGITS: usize = 20;
const LOCK: &str = "lock";
const LOCK_WAIT: Duration = Duration::from_secs(60);
const MAX_READERS: usize = 16;

type ReaderCache = Mutex<(Vec<(u64, Arc<File>)>, u64)>;

/// Storage for the group log's segments (recovery first, then the writer thread).
pub trait SegmentStorage: Send + Sync + 'static {
    /// Numbers of the segments present, in any order.
    ///
    /// # Errors
    /// Returns the storage's I/O error.
    fn segments(&self) -> io::Result<Vec<u64>>;

    /// The full contents of a segment.
    ///
    /// # Errors
    /// Returns the storage's I/O error.
    fn read(&self, segment: u64) -> io::Result<Vec<u8>>;

    /// Reads `length` bytes of `segment` from `offset` (ADR-024).
    ///
    /// # Errors
    /// The segment cannot be read, or holds fewer bytes there.
    fn read_at(&self, segment: u64, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        let bytes = self.read(segment)?;
        usize::try_from(offset)
            .ok()
            .and_then(|start| bytes.get(start..start.checked_add(length)?))
            .map(<[u8]>::to_vec)
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))
    }

    /// Reads exact `buffer.len()` bytes of `segment` from `offset` (ADR-049).
    ///
    /// # Errors
    /// Returns `NotFound`, `UnexpectedEof`, or the storage's I/O error.
    fn read_into(&self, segment: u64, offset: u64, buffer: &mut [u8]) -> io::Result<()> {
        let bytes = self.read_at(segment, offset, buffer.len())?;
        if bytes.len() != buffer.len() {
            return Err(io::Error::new(ErrorKind::UnexpectedEof, "short read"));
        }
        buffer.copy_from_slice(&bytes);
        Ok(())
    }

    /// The length of `segment` in bytes (ADR-049).
    ///
    /// # Errors
    /// Returns `NotFound` or the storage's I/O error.
    fn length(&self, segment: u64) -> io::Result<u64> {
        u64::try_from(self.read(segment)?.len()).map_err(|_| too_long())
    }

    /// Creates an empty segment, durably, and opens it for appending.
    ///
    /// # Errors
    /// Refuses an existing segment and returns the storage's I/O error.
    fn create(&self, segment: u64) -> io::Result<Box<dyn SegmentWriter>>;

    /// Opens an existing segment for appending.
    ///
    /// # Errors
    /// Returns the storage's I/O error.
    fn reopen(&self, segment: u64) -> io::Result<Box<dyn SegmentWriter>>;

    /// Cuts a segment to `length` bytes, durably.
    ///
    /// # Errors
    /// Returns the storage's I/O error.
    fn truncate(&self, segment: u64, length: u64) -> io::Result<()>;

    /// Removes a segment, durably.
    ///
    /// # Errors
    /// Returns the storage's I/O error.
    fn remove(&self, segment: u64) -> io::Result<()>;

    /// Waits for exclusive writer ownership until the guard is dropped (ADR-018, ADR-027).
    ///
    /// # Errors
    /// Returns the storage's I/O error, or `WouldBlock` on timeout.
    fn exclusive(&self) -> io::Result<Box<dyn Send>>;
}

/// The open end of the current segment.
pub trait SegmentWriter: Send {
    /// Appends all of `bytes`.
    ///
    /// # Errors
    /// Returns the storage's I/O error; some of `bytes` may have been written.
    fn append(&mut self, bytes: &[u8]) -> io::Result<()>;

    /// Appends `pieces` in one vectored write (ADR-032).
    ///
    /// # Errors
    /// Returns the storage's I/O error; some pieces may have been written.
    fn append_all(&mut self, pieces: &[&[u8]]) -> io::Result<()> {
        for piece in pieces {
            self.append(piece)?;
        }
        Ok(())
    }

    /// Makes every appended byte durable.
    ///
    /// # Errors
    /// Returns the storage's I/O error.
    fn sync(&mut self) -> io::Result<()>;

    /// Reclaims pre-zeroed trailing space durably (ADR-027).
    ///
    /// # Errors
    /// Returns the storage's I/O error.
    fn seal(&mut self) -> io::Result<()>;
}

/// Segments as files in one directory.
#[derive(Clone, Debug)]
pub struct DirectoryStorage {
    directory: PathBuf,
    readers: Arc<ReaderCache>,
}

impl DirectoryStorage {
    /// Uses `directory`, creating it (and syncing its parent) when missing.
    ///
    /// # Errors
    /// Returns the I/O error of creating or syncing the directory.
    pub fn open(directory: &Path) -> io::Result<Self> {
        match fs::create_dir(directory) {
            Ok(()) => sync_directory(parent(directory))?,
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
        Ok(Self {
            directory: directory.to_path_buf(),
            readers: Arc::default(),
        })
    }

    /// The file holding `segment`.
    #[must_use]
    pub fn segment_path(&self, segment: u64) -> PathBuf {
        self.directory.join(format!("{segment:020}{SUFFIX}"))
    }

    fn cached_reader(&self, segment: u64) -> Result<Arc<File>, u64> {
        let mut state = self.readers.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(index) = state.0.iter().position(|(id, _)| *id == segment) else {
            return Err(state.1);
        };
        let (id, file) = state.0.remove(index);
        state.0.push((id, Arc::clone(&file)));
        Ok(file)
    }

    fn cache_reader(&self, segment: u64, generation: u64, file: &Arc<File>) {
        let mut state = self.readers.lock().unwrap_or_else(PoisonError::into_inner);
        if state.1 != generation || state.0.iter().any(|(id, _)| *id == segment) {
            return;
        }
        if state.0.len() >= MAX_READERS {
            state.0.remove(0);
        }
        state.0.push((segment, Arc::clone(file)));
    }

    fn reader(&self, segment: u64) -> io::Result<Arc<File>> {
        let generation = match self.cached_reader(segment) {
            Ok(file) => return Ok(file),
            Err(generation) => generation,
        };
        let file = Arc::new(File::open(self.segment_path(segment))?);
        self.cache_reader(segment, generation, &file);
        Ok(file)
    }
}

fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn sync_directory(directory: &Path) -> io::Result<()> {
    File::open(directory)?.sync_all()
}

fn segment_number(name: &str) -> Option<u64> {
    let digits = name.strip_suffix(SUFFIX)?;
    let all_digits = digits.len() == DIGITS && digits.bytes().all(|byte| byte.is_ascii_digit());
    all_digits.then(|| digits.parse().ok()).flatten()
}

/// Pre-zeroed lookahead bounds (64 KiB ..= 4 MiB, ADR-027).
const AHEAD: (u64, u64) = (64 * 1024, 4 * 1024 * 1024);

static ZEROS: [u8; 256 * 1024] = [0; 256 * 1024];

fn too_long() -> io::Error {
    io::Error::other("segment length overflows")
}

/// Vectored write of `pieces` starting at `at` (ADR-032).
fn write_pieces_at(file: &mut (impl Write + Seek), pieces: &[&[u8]], at: u64) -> io::Result<()> {
    file.seek(SeekFrom::Start(at))?;
    let mut slices: Vec<IoSlice<'_>> = pieces.iter().map(|piece| IoSlice::new(piece)).collect();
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

struct FileWriter {
    file: File,
    end: u64,
    length: u64,
}

impl FileWriter {
    fn new(file: File) -> io::Result<Self> {
        let length = file.metadata()?.len();
        Ok(Self {
            file,
            end: length,
            length,
        })
    }

    fn set_aside(&mut self) -> io::Result<()> {
        let target = self
            .end
            .checked_add(self.end.clamp(AHEAD.0, AHEAD.1))
            .ok_or_else(too_long)?;
        let mut at = self.length.max(self.end);
        while at < target {
            let left = usize::try_from(target.saturating_sub(at)).unwrap_or(usize::MAX);
            let zeros = ZEROS.get(..left.min(ZEROS.len())).unwrap_or(&ZEROS);
            self.file.write_all_at(zeros, at)?;
            at = at
                .checked_add(u64::try_from(zeros.len()).map_err(|_| too_long())?)
                .ok_or_else(too_long)?;
        }
        self.length = at;
        Ok(())
    }
}

impl SegmentWriter for FileWriter {
    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.append_all(&[bytes])
    }

    fn append_all(&mut self, pieces: &[&[u8]]) -> io::Result<()> {
        if let [bytes] = pieces {
            self.file.write_all_at(bytes, self.end)?;
        } else {
            write_pieces_at(&mut self.file, pieces, self.end)?;
        }
        let added = pieces
            .iter()
            .try_fold(0_u64, |total, piece| {
                total.checked_add(u64::try_from(piece.len()).ok()?)
            })
            .ok_or_else(too_long)?;
        self.end = self.end.checked_add(added).ok_or_else(too_long)?;
        if self.end > self.length {
            self.set_aside()?;
        }
        Ok(())
    }

    fn sync(&mut self) -> io::Result<()> {
        self.file.sync_data()
    }

    fn seal(&mut self) -> io::Result<()> {
        if self.length > self.end {
            self.file.set_len(self.end)?;
            self.file.sync_all()?;
            self.length = self.end;
        }
        Ok(())
    }
}

impl SegmentStorage for DirectoryStorage {
    fn segments(&self) -> io::Result<Vec<u64>> {
        fs::read_dir(&self.directory)?
            .map(|entry| -> io::Result<_> {
                Ok(entry?.file_name().to_str().and_then(segment_number))
            })
            .filter_map(Result::transpose)
            .collect()
    }

    fn read(&self, segment: u64) -> io::Result<Vec<u8>> {
        fs::read(self.segment_path(segment))
    }

    fn read_at(&self, segment: u64, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        let mut bytes = vec![0; length];
        self.read_into(segment, offset, &mut bytes)?;
        Ok(bytes)
    }

    fn read_into(&self, segment: u64, offset: u64, buffer: &mut [u8]) -> io::Result<()> {
        self.reader(segment)?.read_exact_at(buffer, offset)
    }

    fn length(&self, segment: u64) -> io::Result<u64> {
        fs::metadata(self.segment_path(segment)).map(|metadata| metadata.len())
    }

    fn create(&self, segment: u64) -> io::Result<Box<dyn SegmentWriter>> {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(self.segment_path(segment))?;
        sync_directory(&self.directory)?;
        Ok(Box::new(FileWriter::new(file)?))
    }

    fn reopen(&self, segment: u64) -> io::Result<Box<dyn SegmentWriter>> {
        let file = OpenOptions::new()
            .write(true)
            .open(self.segment_path(segment))?;
        Ok(Box::new(FileWriter::new(file)?))
    }

    fn truncate(&self, segment: u64, length: u64) -> io::Result<()> {
        let file = OpenOptions::new()
            .write(true)
            .open(self.segment_path(segment))?;
        file.set_len(length)?;
        file.sync_all()
    }

    fn remove(&self, segment: u64) -> io::Result<()> {
        let removed = fs::remove_file(self.segment_path(segment));
        let mut state = self.readers.lock().unwrap_or_else(PoisonError::into_inner);
        state.0.retain(|(id, _)| *id != segment);
        state.1 = state.1.wrapping_add(1);
        drop(state);
        removed?;
        sync_directory(&self.directory)
    }

    fn exclusive(&self) -> io::Result<Box<dyn Send>> {
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.directory.join(LOCK))?;
        let until = Instant::now().checked_add(LOCK_WAIT);
        loop {
            match file.try_lock() {
                Ok(()) => return Ok(Box::new(file)),
                Err(TryLockError::WouldBlock)
                    if until.is_some_and(|until| Instant::now() < until) =>
                {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(TryLockError::WouldBlock) => return Err(ErrorKind::WouldBlock.into()),
                Err(TryLockError::Error(error)) => return Err(error),
            }
        }
    }
}

#[cfg(test)]
mod tests;
