//! Appending to one cold file (ADR-016).

use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::sync::Arc;

use super::{ColdStore, Location};

/// An image this large is written from the caller's bytes, not from a copy.
const DIRECT_BYTES: usize = 64 * 1024;

#[cfg(test)]
pub(super) mod fault;

/// Appends images to one cold file.
pub struct ColdWriter {
    pub(super) store: Arc<ColdStore>,
    /// The file, unless the writer let it go ([`Self::let_go`]).
    pub(super) handle: Option<File>,
    pub(super) file: u64,
    pub(super) length: u64,
    /// Appended images not yet written to the file.
    pub(super) buffer: Vec<u8>,
    pub(super) dirty: bool,
    /// Whether the directory entry of the file is durable.
    pub(super) named: bool,
    /// Whether a write or sync failed. A failed write may have stored part
    /// of its bytes, so `length` no longer names the end of the file, and a
    /// failed sync may have lost written pages: the file takes no more.
    pub(super) broken: bool,
}

impl ColdWriter {
    /// The file this writer appends to.
    #[must_use]
    pub const fn file(&self) -> u64 {
        self.file
    }

    /// Bytes appended so far, written or not.
    #[must_use]
    pub fn length(&self) -> u64 {
        self.length
            .saturating_add(u64::try_from(self.buffer.len()).unwrap_or(u64::MAX))
    }

    /// Whether a write or sync failed; the writer then only seals.
    #[must_use]
    pub(super) const fn is_broken(&self) -> bool {
        self.broken
    }

    /// Whether the writer has its file open.
    #[cfg(test)]
    pub(super) const fn is_open(&self) -> bool {
        self.handle.is_some()
    }

    /// Closes the file until the next write opens it again, for a writer
    /// that gets no images now. What was written to it is made durable
    /// first, since a sync through another handle may not tell of a write
    /// that failed; what waits in the buffer stays there. A failure breaks
    /// the writer, so the next [`Self::sync`] tells of it.
    pub(super) fn let_go(&mut self) {
        if self.dirty {
            drop(self.sync());
        }
        self.handle = None;
        if self.buffer.is_empty() {
            self.buffer = Vec::new();
        }
    }

    /// Reserves space in the internal staging buffer for upcoming appends.
    pub(super) fn reserve(&mut self, additional: usize) {
        self.buffer.reserve(additional);
    }

    /// Appends one image to the writer's buffer, or a big one to the file
    /// itself, so that a round of them is not in memory twice; readable after the next [`Self::flush`], durable after the
    /// next [`Self::sync`].
    ///
    /// # Errors
    /// The image is larger than a record can hold, a write failed, or an
    /// earlier write or sync did.
    pub fn append(&mut self, image: &[u8]) -> io::Result<Location> {
        self.usable()?;
        let length = u32::try_from(image.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "cold image too large"))?;
        let location = Location {
            file: self.file,
            offset: self.length(),
            length,
        };
        self.buffer.extend_from_slice(&length.to_be_bytes());
        self.buffer
            .extend_from_slice(&crc32fast::hash(image).to_be_bytes());
        if image.len() >= DIRECT_BYTES {
            self.flush()?;
            self.write_through(image)?;
        } else {
            self.buffer.extend_from_slice(image);
        }
        Ok(location)
    }

    /// Writes `bytes` to the file past the buffer, which is empty.
    fn write_through(&mut self, bytes: &[u8]) -> io::Result<()> {
        let added = u64::try_from(bytes.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "cold batch too large"))?;
        self.write_out(bytes)?;
        self.length = self.length.saturating_add(added);
        self.dirty = true;
        Ok(())
    }

    /// Appends a contiguous slice of pre-framed `[u32 len][u32 crc32][image]`
    /// records. Large slices write directly to the file without copying into
    /// `self.buffer`.
    pub(super) fn append_preframed(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.usable()?;
        if bytes.is_empty() {
            return Ok(());
        }
        if bytes.len() >= 128 * 1024 || (self.buffer.is_empty() && bytes.len() >= DIRECT_BYTES) {
            self.flush()?;
            return self.write_through(bytes);
        }
        self.buffer.extend_from_slice(bytes);
        Ok(())
    }

    /// Writes the buffered images to the file with one call.
    ///
    /// # Errors
    /// The write failed, now or before; the writer takes no more images.
    pub fn flush(&mut self) -> io::Result<()> {
        self.usable()?;
        if self.buffer.is_empty() {
            return Ok(());
        }
        let buffer = std::mem::take(&mut self.buffer);
        let written = self.write_out(&buffer);
        self.buffer = buffer;
        written?;
        self.length = self.length();
        self.buffer.clear();
        if self.buffer.capacity() > 16 * 1024 * 1024 {
            self.buffer.shrink_to(1024 * 1024);
        }
        self.dirty = true;
        Ok(())
    }

    /// Makes every appended image durable.
    ///
    /// # Errors
    /// A write or sync failed, now or before; the images may or may not
    /// survive a crash, and the writer takes no more.
    pub fn sync(&mut self) -> io::Result<()> {
        self.flush()?;
        if self.dirty {
            let synced = self.sync_file();
            self.broken |= synced.is_err();
            synced?;
            self.dirty = false;
        }
        if !self.named {
            let named =
                File::open(&self.store.directory).and_then(|directory| directory.sync_all());
            self.broken |= named.is_err();
            named?;
            self.named = true;
        }
        Ok(())
    }

    /// Syncs and closes the file for appends; it is deleted once no stub
    /// points into it. A broken writer is closed without writing what it
    /// still holds: no answered image is among it.
    ///
    /// # Errors
    /// The sync or a deletion failed; the file is closed either way.
    pub fn seal(mut self) -> io::Result<()> {
        let synced = if self.broken { Ok(()) } else { self.sync() };
        let sealed = self.store.seal(self.file);
        synced.and(sealed)
    }

    /// The file, opened again if the writer let it go. No one deletes a file
    /// that is not sealed, so it is there.
    fn open(&mut self) -> io::Result<&mut File> {
        let handle = match self.handle.take() {
            Some(handle) => handle,
            None => OpenOptions::new()
                .append(true)
                .open(self.store.path(self.file))?,
        };
        Ok(self.handle.insert(handle))
    }

    fn usable(&self) -> io::Result<()> {
        if self.broken {
            return Err(io::Error::other("the cold file failed an earlier write"));
        }
        Ok(())
    }

    /// Writes `bytes` at the end of the file; a failure breaks the writer.
    fn write_out(&mut self, bytes: &[u8]) -> io::Result<()> {
        let written = self.write_file(bytes);
        self.broken |= written.is_err();
        written
    }

    fn write_file(&mut self, bytes: &[u8]) -> io::Result<()> {
        #[cfg(test)]
        if let Some(kept) = fault::take_write(&self.store.directory) {
            self.open()?.write_all(bytes.get(..kept).unwrap_or(bytes))?;
            return Err(io::Error::other("injected partial cold write"));
        }
        self.open()?.write_all(bytes)
    }

    /// Makes the file's written bytes durable.
    fn sync_file(&mut self) -> io::Result<()> {
        #[cfg(test)]
        if fault::take_sync(&self.store.directory) {
            return Err(io::Error::other("injected cold sync failure"));
        }
        self.open()?.sync_data()
    }
}
