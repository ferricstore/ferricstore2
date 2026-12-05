//! A group snapshot being written (ADR-018, ADR-022): its body is a run of
//! items, inline bytes or a part named in their place, behind a header that
//! ends with the stored and the inlined length.

use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use sha2::{Digest, Sha256};
use wf_ports::consensus::log::{ConsensusLogError, SnapshotSink, SnapshotWrite};

use super::parts::Parts;
use super::{INLINE, PART, closed, failed};

/// Inline bytes gathered into one item.
const INLINE_ITEM_BYTES: usize = 1024 * 1024;

/// A snapshot being written.
pub(super) struct Sink {
    pub(super) id: u64,
    pub(super) out: Option<BufWriter<File>>,
    pub(super) temp: PathBuf,
    pub(super) finished: PathBuf,
    pub(super) closed: Arc<AtomicBool>,
    pub(super) parts: Arc<Parts>,
    /// Renamed to its finished file.
    pub(super) renamed: bool,
    pub(super) digest: Sha256,
    /// Bytes of the stored body so far.
    pub(super) stored: u64,
    /// Bytes a reader gets so far: inline bytes and named parts.
    pub(super) inlined: u64,
    /// Inline bytes not yet written as an item.
    pub(super) pending: Vec<u8>,
    /// Parts this snapshot names, held until it is dropped.
    pub(super) named: Vec<u64>,
    /// Whether a part was written, so their directory needs a sync.
    pub(super) wrote_part: bool,
}

fn add(total: u64, bytes: usize) -> io::Result<u64> {
    u64::try_from(bytes)
        .ok()
        .and_then(|bytes| total.checked_add(bytes))
        .ok_or_else(|| io::Error::other("group snapshot too large"))
}

impl Sink {
    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Writes stored body bytes.
    fn emit(&mut self, bytes: &[u8]) -> io::Result<()> {
        let out = self
            .out
            .as_mut()
            .ok_or_else(|| io::Error::other("group snapshot already finished"))?;
        out.write_all(bytes)?;
        self.digest.update(bytes);
        self.stored = add(self.stored, bytes.len())?;
        Ok(())
    }

    /// Writes the pending inline bytes as one item.
    fn flush_pending(&mut self) -> io::Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let pending = std::mem::take(&mut self.pending);
        let length = u32::try_from(pending.len()).map_err(io::Error::other)?;
        let mut header = vec![INLINE];
        header.extend_from_slice(&length.to_be_bytes());
        self.emit(&header)?;
        self.emit(&pending)?;
        self.inlined = add(self.inlined, pending.len())?;
        self.pending = pending;
        self.pending.clear();
        Ok(())
    }

    /// Names part `id` of `length` bytes here; it is then held until the
    /// sink is dropped.
    fn name(&mut self, id: u64, length: u64) -> io::Result<()> {
        let inlined = self
            .inlined
            .checked_add(length)
            .ok_or_else(|| io::Error::other("group snapshot too large"))?;
        let mut item = vec![PART];
        item.extend_from_slice(&id.to_be_bytes());
        self.emit(&item)?;
        self.inlined = inlined;
        self.named.push(id);
        Ok(())
    }

    fn complete(&mut self) -> io::Result<u64> {
        if self.is_closed() {
            return Err(closed());
        }
        self.flush_pending()?;
        let out = self
            .out
            .take()
            .ok_or_else(|| io::Error::other("group snapshot already finished"))?;
        let mut file = out.into_inner().map_err(io::IntoInnerError::into_error)?;
        let mut digest = std::mem::take(&mut self.digest);
        digest.update(self.stored.to_be_bytes());
        digest.update(self.inlined.to_be_bytes());
        file.write_all(&digest.finalize())?;
        file.write_all_at(&self.stored.to_be_bytes(), 16)?;
        file.write_all_at(&self.inlined.to_be_bytes(), 24)?;
        file.sync_all()?;
        drop(file);
        if self.wrote_part {
            self.parts.sync()?;
        }
        // The syncs may take long: the store may have closed meanwhile.
        if self.is_closed() {
            return Err(closed());
        }
        // Linked only when no write of this snapshot finished first; a later
        // one keeps the first's file and answers with its length.
        let inlined = match fs::hard_link(&self.temp, &self.finished) {
            Ok(()) => self.inlined,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                let mut length = [0; 8];
                File::open(&self.finished)?.read_exact_at(&mut length, 24)?;
                u64::from_be_bytes(length)
            }
            Err(error) => return Err(error),
        };
        self.renamed = true;
        // Left behind, the temp file goes when the store next opens.
        drop(fs::remove_file(&self.temp));
        Ok(inlined)
    }
}

impl Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.out.is_none() {
            return Err(io::Error::other("group snapshot already finished"));
        }
        self.pending.extend_from_slice(bytes);
        if self.pending.len() >= INLINE_ITEM_BYTES {
            self.flush_pending()?;
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flush_pending()?;
        self.out.as_mut().map_or(Ok(()), Write::flush)
    }
}

impl SnapshotWrite for Sink {
    fn part(&mut self, bytes: &[u8]) -> io::Result<Option<u64>> {
        self.flush_pending()?;
        let length = u64::try_from(bytes.len()).map_err(io::Error::other)?;
        // Held once written, so no collection takes it before it is named.
        if self.is_closed() {
            return Err(closed());
        }
        let id = self.parts.write(bytes, &self.closed)?;
        self.wrote_part = true;
        if let Err(error) = self.name(id, length) {
            self.parts.release(&[id]);
            return Err(error);
        }
        Ok(Some(id))
    }

    fn reuse(&mut self, id: u64) -> io::Result<bool> {
        self.flush_pending()?;
        self.parts.hold(&[id]);
        let named = match self.parts.length(id) {
            Ok(Some(length)) => self.name(id, length).map(|()| true),
            Ok(None) => Ok(false),
            Err(error) => Err(error),
        };
        if !matches!(named, Ok(true)) {
            self.parts.release(&[id]);
        }
        named
    }
}

impl SnapshotSink for Sink {
    fn finish(mut self: Box<Self>) -> Result<u64, ConsensusLogError> {
        let id = self.id;
        self.complete()
            .map_err(|error| failed(&format!("snapshot {id}: {error}")))
    }
}

impl Drop for Sink {
    fn drop(&mut self) {
        self.parts.release(&self.named);
        // Not finished: nothing of it may stay visible, unless the store
        // closed, when its files are left to the store opened next.
        if !self.renamed && !self.is_closed() {
            drop(fs::remove_file(&self.temp));
        }
    }
}
