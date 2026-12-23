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

use super::parts::{Parts, StagedPart};
use super::{INLINE, PART, closed, failed};

/// Inline bytes gathered into one item.
const INLINE_ITEM_BYTES: usize = 1024 * 1024;

/// Most parts staged at once: each keeps its file open until committed, and
/// a follower installing a big snapshot gets every part it names, so more
/// would run out of file descriptors (256 by default on macOS).
const MAX_STAGED_PARTS: usize = 64;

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
    /// The parts among them this snapshot wrote.
    pub(super) created: Vec<u64>,
    /// New parts written to `.part.tmp` and awaiting batch sync + rename,
    /// at [`Self::complete`] or once [`MAX_STAGED_PARTS`] wait.
    pub(super) staged_parts: Vec<StagedPart>,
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
        let staged = std::mem::take(&mut self.staged_parts);
        if !staged.is_empty() {
            self.parts.commit_staged(staged, &self.closed)?;
        }
        file.sync_all()?;
        drop(file);
        if self.wrote_part {
            self.parts.sync()?;
        }
        // The syncs may take long: the store may have closed meanwhile.
        if self.is_closed() {
            return Err(closed());
        }
        // The last write of a snapshot to finish replaces any finished file
        // of it: one an earlier write left may name parts since collected.
        fs::rename(&self.temp, &self.finished)?;
        self.renamed = true;
        Ok(self.inlined)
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
        // Held once staged, so no collection takes it before it is named.
        if self.is_closed() {
            return Err(closed());
        }
        let staged = self.parts.stage(bytes)?;
        let id = staged.id;
        self.wrote_part = true;
        if let Err(error) = self.name(id, length) {
            self.parts.discard_staged(vec![staged], &self.closed);
            self.parts.release(&[id]);
            return Err(error);
        }
        self.created.push(id);
        self.staged_parts.push(staged);
        if self.staged_parts.len() >= MAX_STAGED_PARTS {
            let staged = std::mem::take(&mut self.staged_parts);
            self.parts.commit_staged(staged, &self.closed)?;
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
        if matches!(named, Ok(true)) {
            self.parts.mark_shared(id);
        } else {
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
        let staged = std::mem::take(&mut self.staged_parts);
        if !staged.is_empty() {
            self.parts.discard_staged(staged, &self.closed);
        }
        // Not finished: nothing of it may stay visible, unless the store
        // closed, when its files are left to the store opened next.
        if !self.renamed && !self.is_closed() {
            drop(fs::remove_file(&self.temp));
            self.parts.release_removing(&self.named, &self.created);
        } else {
            self.parts.release(&self.named);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::atomic::AtomicU64;

    use super::*;

    static NEXT: AtomicU64 = AtomicU64::new(0);

    /// Two staged parts in a new directory, the second's final name taken
    /// by a directory that is not empty (its rename fails).
    fn staged_pair() -> io::Result<(Parts, PathBuf, Vec<StagedPart>)> {
        let directory = std::env::temp_dir().join(format!(
            "wf-sink-commit-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let parts = Parts::open(directory.clone())?;
        let staged = vec![parts.stage(b"one")?, parts.stage(b"two")?];
        let second = staged.get(1).map_or(0, |part| part.id);
        fs::create_dir_all(directory.join(format!("{second:020}.part")).join("x"))?;
        Ok((parts, directory, staged))
    }

    fn temps(directory: &Path) -> io::Result<usize> {
        let mut count = 0;
        for entry in fs::read_dir(directory)? {
            count += usize::from(entry?.file_name().to_string_lossy().ends_with(".part.tmp"));
        }
        Ok(count)
    }

    #[test]
    fn a_commit_that_fails_removes_the_temp_files_it_did_not_rename() -> io::Result<()> {
        let (parts, directory, staged) = staged_pair()?;
        assert!(
            parts
                .commit_staged(staged, &AtomicBool::new(false))
                .is_err()
        );
        assert_eq!(temps(&directory)?, 0);
        Ok(())
    }

    /// A closed store's temp files are left to the store opened next.
    #[test]
    fn a_commit_that_finds_the_store_closed_leaves_its_temp_files() -> io::Result<()> {
        let (parts, directory, staged) = staged_pair()?;
        assert!(parts.commit_staged(staged, &AtomicBool::new(true)).is_err());
        assert_eq!(temps(&directory)?, 2);
        drop(fs::remove_dir_all(&directory));
        Ok(())
    }

    /// `begin_gc` prevents collection from deleting a part that was pinned
    /// when the scan began (even if released before `collect`) or a part
    /// created and released after the scan began.
    #[test]
    fn begin_gc_protects_parts_created_or_released_after_scan_begins() -> io::Result<()> {
        use std::collections::HashSet;

        let directory = std::env::temp_dir().join(format!(
            "wf-parts-gc-watermark-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let parts = Parts::open(directory.clone())?;
        let open_flag = AtomicBool::new(false);

        let dead = parts.stage(b"dead")?;
        let dead_id = dead.id;
        parts.commit_staged(vec![dead], &open_flag)?;
        parts.release(&[dead_id]);

        let pinned = parts.stage(b"pinned")?;
        let pinned_id = pinned.id;
        parts.commit_staged(vec![pinned], &open_flag)?;

        let (gc, watermark, pinned_before) = parts.begin_gc();

        // Simulate concurrent release of `pinned` and creation + release of a
        // new part while snapshot files are being scanned.
        parts.release(&[pinned_id]);
        let fresh = parts.stage(b"fresh")?;
        let fresh_id = fresh.id;
        parts.commit_staged(vec![fresh], &open_flag)?;
        parts.release(&[fresh_id]);

        let empty = HashSet::new();
        parts.collect(watermark, &pinned_before, &empty)?;
        drop(gc);
        assert_eq!(parts.length(dead_id)?, None, "unheld dead part collected");
        assert_eq!(
            parts.length(pinned_id)?,
            Some(6),
            "part pinned at scan start must survive"
        );
        assert_eq!(
            parts.length(fresh_id)?,
            Some(5),
            "part created after watermark must survive"
        );

        // On the next cycle with neither held nor referenced, both are collected.
        let (next_gc, next_watermark, next_pinned) = parts.begin_gc();
        parts.collect(next_watermark, &next_pinned, &empty)?;
        drop(next_gc);
        assert_eq!(parts.length(pinned_id)?, None);
        assert_eq!(parts.length(fresh_id)?, None);

        drop(fs::remove_dir_all(&directory));
        Ok(())
    }

    /// An older part (`id < watermark`) held via `Parts::hold` (e.g.
    /// `Sink::reuse`) and released between `begin_gc` and `collect` must
    /// survive that GC cycle and become collectible on the next cycle.
    #[test]
    fn begin_gc_protects_older_part_reused_and_released_during_scan() -> io::Result<()> {
        use std::collections::HashSet;

        let directory = std::env::temp_dir().join(format!(
            "wf-parts-gc-reuse-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let parts = Parts::open(directory.clone())?;
        let open_flag = AtomicBool::new(false);

        let reused = parts.stage(b"reused")?;
        let reused_id = reused.id;
        parts.commit_staged(vec![reused], &open_flag)?;
        parts.release(&[reused_id]);

        let dead = parts.stage(b"dead")?;
        let dead_id = dead.id;
        parts.commit_staged(vec![dead], &open_flag)?;
        parts.release(&[dead_id]);

        let (gc, watermark, pinned_before) = parts.begin_gc();
        assert!(reused_id < watermark);
        assert!(!pinned_before.contains(&reused_id));

        parts.hold(&[reused_id]);
        parts.release(&[reused_id]);

        let empty = HashSet::new();
        parts.collect(watermark, &pinned_before, &empty)?;
        drop(gc);
        assert_eq!(parts.length(dead_id)?, None);
        assert_eq!(parts.length(reused_id)?, Some(6));

        let (next_gc, next_watermark, next_pinned) = parts.begin_gc();
        parts.collect(next_watermark, &next_pinned, &empty)?;
        drop(next_gc);
        assert_eq!(parts.length(reused_id)?, None);

        drop(fs::remove_dir_all(&directory));
        Ok(())
    }
}
