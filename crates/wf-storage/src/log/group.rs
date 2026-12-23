//! Node-local group-committed log (ADR-011).
//!
//! Every shard group appends to one log. A single writer thread takes all
//! queued batches, writes them as blocks with one write and one sync, and only
//! then publishes them as durable, so one device flush covers every group's
//! appends. A batch is never split across blocks, so recovery replays it whole
//! or not at all.
//!
//! The log is a run of numbered segments. The writer starts a new segment when
//! the next write would pass the size limit, or when asked to rotate. After a
//! checkpoint covers everything before a rotation, [`GroupLog::remove_before`]
//! deletes the older segments, oldest first, so a crash leaves only a missing
//! prefix.
//!
//! A segment writes zeros ahead of its appends, so an append's sync changes
//! no file length, and gives the space back before the next segment starts
//! and as the log closes cleanly (ADR-027).
//!
//! Recovery keeps every complete block. A bad end of the last segment is a
//! torn tail from the final unsynced write and is cut, with any space set
//! aside after it. Damage anywhere else, or a missing middle segment, refuses
//! to open instead of dropping acknowledged records. A failed write, sync or
//! segment creation fences the log until it is reopened.

mod block;
mod error;
mod open;
mod positions;
mod reads;
mod record;
mod recovery;
mod storage;
mod timing;
mod writer;

use std::sync::Arc;
use std::thread::JoinHandle;

pub use error::GroupLogError;
pub use open::{Recovered, Replayed};
pub(super) use record::PREFIX_BYTES;
use record::RawBatch;
pub use storage::{DirectoryStorage, SegmentStorage, SegmentWriter};
pub use timing::{LogGauge, LogReading, SYNC_BOUNDS_NS, SyncTimes};
use writer::{Item, Shared};

/// Whether `bytes`, a segment's, are whole blocks to their end (ADR-049).
#[cfg(test)]
#[must_use]
pub(crate) fn whole_blocks(bytes: &[u8], max_block_bytes: usize) -> bool {
    block::verify_whole(bytes, max_block_bytes)
}

fn read_exact_or_eof(source: &mut impl std::io::Read, buf: &mut [u8]) -> std::io::Result<bool> {
    use std::io::ErrorKind;

    match source.read_exact(buf) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => Ok(false),
        Err(error) => Err(error),
    }
}

/// Streams `length` bytes from `source` one group-log block at a time into
/// `write_piece`, validating every block with a single reusable `buffer`
/// (ADR-049).
///
/// Returns `Ok(true)` when `source` yields exactly `length` bytes of whole
/// valid blocks, and `Ok(false)` when `length` stops mid-block, `source` ends
/// early, or any block header, length bound, checksum or record framing is
/// invalid.
///
/// # Errors
/// Returns any I/O error from reading `source` (other than unexpected EOF,
/// which returns `Ok(false)`) or from `write_piece`.
pub(crate) fn stream_whole_blocks(
    source: &mut impl std::io::Read,
    length: u64,
    max_block_bytes: usize,
    buffer: &mut Vec<u8>,
    write_piece: &mut dyn FnMut(&[u8]) -> std::io::Result<()>,
) -> std::io::Result<bool> {
    let mut remaining = length;
    let header_len = u64::try_from(block::BLOCK_HEADER_BYTES).unwrap_or(u64::MAX);
    let mut header = [0_u8; block::BLOCK_HEADER_BYTES];
    while remaining > 0 {
        if remaining < header_len || !read_exact_or_eof(source, &mut header)? {
            return Ok(false);
        }
        let Some(size) = block::block_size(&header)
            .filter(|&size| size >= block::BLOCK_HEADER_BYTES && size <= max_block_bytes)
        else {
            return Ok(false);
        };
        let Ok(size_u64) = u64::try_from(size) else {
            return Ok(false);
        };
        if size_u64 > remaining {
            return Ok(false);
        }
        if buffer.len() < size {
            buffer.resize(size, 0);
        }
        let Some(block) = buffer.get_mut(..size) else {
            return Ok(false);
        };
        let Some((head, tail)) = block.split_at_mut_checked(block::BLOCK_HEADER_BYTES) else {
            return Ok(false);
        };
        head.copy_from_slice(&header);
        if !read_exact_or_eof(source, tail)? {
            return Ok(false);
        }
        let block: &[u8] = block;
        if !block::verify_whole(block, max_block_bytes) {
            return Ok(false);
        }
        write_piece(block)?;
        remaining = remaining.saturating_sub(size_u64);
    }
    Ok(true)
}

/// As [`stream_whole_blocks`], handing `each` the blocks' records one at a
/// time (ADR-052).
///
/// # Errors
/// As [`stream_whole_blocks`], with `each`'s for `write_piece`'s.
pub(crate) fn stream_records(
    source: &mut impl std::io::Read,
    length: u64,
    max_block_bytes: usize,
    buffer: &mut Vec<u8>,
    each: &mut dyn FnMut(&[u8]) -> std::io::Result<()>,
) -> std::io::Result<bool> {
    let mut framed = true;
    let whole = stream_whole_blocks(source, length, max_block_bytes, buffer, &mut |piece| {
        framed = framed && block::visit_valid(piece, &mut |record: &[u8]| each(record))?;
        Ok(())
    })?;
    Ok(whole && framed)
}

/// Size limits for records, blocks and segments.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GroupLogLimits {
    /// Largest accepted record.
    pub max_record_bytes: usize,
    /// Largest block, header included; one batch must fit in one block.
    pub max_block_bytes: usize,
    /// Segment size that starts a new segment; one write is never split, so a
    /// segment can exceed it by one write.
    pub max_segment_bytes: u64,
    /// Record bytes queued for the writer at which appenders wait for it to
    /// take them (ADR-017); one batch may take the queue past it.
    pub max_queued_bytes: usize,
}

impl Default for GroupLogLimits {
    fn default() -> Self {
        Self {
            max_record_bytes: 16 * 1024 * 1024,
            max_block_bytes: 64 * 1024 * 1024,
            max_segment_bytes: 128 * 1024 * 1024,
            max_queued_bytes: 64 * 1024 * 1024,
        }
    }
}

/// Where a record is (ADR-024): its block's segment and offset, and its
/// index in the block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Position {
    /// The segment.
    pub segment: u64,
    /// The block's offset in the segment.
    pub offset: u64,
    /// The record's index in the block.
    pub index: u32,
}

/// The open log. Dropping it writes and syncs every queued batch, then stops
/// the writer; a closed log's writer stops on its own (`close`).
pub struct GroupLog {
    shared: Arc<Shared>,
    /// For reading blocks back (ADR-024).
    storage: Arc<dyn SegmentStorage>,
    limits: GroupLogLimits,
    writer: Option<JoinHandle<()>>,
}

impl GroupLog {
    /// Queues one record and returns its sequence for [`Self::wait_durable`].
    ///
    /// # Errors
    /// Refuses an oversized record, a closed log and a fenced log.
    pub fn append(&self, record: Vec<u8>) -> Result<u64, GroupLogError> {
        self.append_batch(vec![record])
    }

    /// Queues records that recovery replays whole or not at all, and returns
    /// the batch's sequence for [`Self::wait_durable`].
    ///
    /// # Errors
    /// Refuses an empty or oversized batch, a closed log and a fenced log.
    pub fn append_batch(&self, records: Vec<Vec<u8>>) -> Result<u64, GroupLogError> {
        self.enqueue_batch(RawBatch::Owned(records))
    }

    /// Queues records packed contiguously in `bytes`, with `lengths` holding
    /// each record's byte length in order, and returns the batch's sequence
    /// for [`Self::wait_durable`]. Recovery replays them whole or not at all,
    /// identically to [`Self::append_batch`].
    ///
    /// # Errors
    /// Refuses an empty batch, mismatched `bytes`/`lengths` totals, an
    /// oversized record or batch, a closed log, and a fenced log.
    pub fn append_packed_batch(
        &self,
        bytes: Vec<u8>,
        lengths: Vec<u32>,
    ) -> Result<u64, GroupLogError> {
        self.enqueue_batch(RawBatch::Packed { bytes, lengths })
    }

    /// Queues records already framed as `[u32_be len][record_bytes]...` in a
    /// single contiguous buffer (matching the block payload layout so short
    /// rounds copy into the block in one `memcpy`). Recovery replays them whole
    /// or not at all, identically to [`Self::append_batch`].
    ///
    /// # Errors
    /// Refuses an empty or malformed buffer, an oversized record or batch, a
    /// closed log, and a fenced log.
    pub fn append_framed_batch(&self, bytes: Vec<u8>) -> Result<u64, GroupLogError> {
        self.enqueue_batch(RawBatch::Framed(bytes))
    }

    /// Queues records whose fixed prefix and shared body are written directly
    /// into the block buffer without an intermediate copy (entry log).
    pub(super) fn append_prefixed_batch(
        &self,
        records: Vec<([u8; PREFIX_BYTES], wf_ports::consensus::log::EntryBytes)>,
    ) -> Result<u64, GroupLogError> {
        self.enqueue_batch(RawBatch::Prefixed(records))
    }

    fn enqueue_batch(&self, batch: RawBatch) -> Result<u64, GroupLogError> {
        let batch = batch.validate(self.limits.max_record_bytes, self.limits.max_block_bytes)?;
        self.shared.enqueue(Item::Batch(batch))
    }

    /// Blocks until the item with `sequence` and every earlier one is handled.
    ///
    /// # Errors
    /// Returns the writer's failure if it failed before reaching `sequence`.
    pub fn wait_durable(&self, sequence: u64) -> Result<(), GroupLogError> {
        self.shared.wait(sequence)
    }

    /// Highest sequence already known to be durable (lock-free atomic read).
    #[must_use]
    pub fn durable_through(&self) -> u64 {
        self.shared.durable_through()
    }

    /// Blocks until everything queued before this call is handled.
    ///
    /// # Errors
    /// As [`Self::wait_durable`].
    pub fn settle(&self) -> Result<(), GroupLogError> {
        self.shared.wait(self.shared.last())
    }

    /// Starts a new segment after every earlier append is durable, and returns
    /// its number. Everything appended before this call lives in lower
    /// segments; pass the number to [`Self::remove_before`] once a checkpoint
    /// covers those appends.
    ///
    /// # Errors
    /// Refuses a closed or fenced log; a failed creation fences the log.
    pub fn rotate(&self) -> Result<u64, GroupLogError> {
        let sequence = self.shared.enqueue(Item::Rotate)?;
        self.shared.outcome(sequence)
    }

    /// Removes every segment numbered below `segment`, oldest first, after
    /// every earlier append is durable.
    ///
    /// # Errors
    /// [`GroupLogError::InvalidCheckpoint`] for a segment after the current
    /// one, [`GroupLogError::Unavailable`] when a removal fails (the remaining
    /// segments stay valid and a retry continues), and the refusals of a closed
    /// or fenced log.
    pub fn remove_before(&self, segment: u64) -> Result<(), GroupLogError> {
        let sequence = self.shared.enqueue(Item::RemoveBefore(segment))?;
        self.shared.outcome(sequence).map(drop)
    }

    /// The limits the log was opened with.
    #[must_use]
    pub const fn limits(&self) -> GroupLogLimits {
        self.limits
    }

    /// The segment new appends go to: the newest present segment.
    #[must_use]
    pub fn current_segment(&self) -> u64 {
        self.shared.segment()
    }

    /// Closes the log for good, as its owner stops: queued records are
    /// dropped unwritten, every append, rotation, removal and wait not yet
    /// answered is refused with [`GroupLogError::Closed`] at once, and the
    /// writer stops before its next step, so the segments stay as they are
    /// for whatever opens them next. Only a write already under way
    /// finishes; its records were never reported durable.
    pub fn close(&self) {
        self.shared.close();
    }

    /// Keeps where each batch appended from now on went, for
    /// [`Self::position`] (ADR-024).
    pub fn track_positions(&self) {
        self.shared.positions.track();
    }

    /// Where batch `sequence`'s first record went, once written, for a log
    /// that tracks positions; given once.
    #[must_use]
    pub fn position(&self, sequence: u64) -> Option<Position> {
        self.shared.positions.take(sequence)
    }

    /// Drops the positions of the batches before `sequence` not taken: its
    /// owner will not ask for them.
    pub fn forget_positions_before(&self, sequence: u64) {
        self.shared.positions.forget_before(sequence);
    }

    /// Syncs performed since open; fewer syncs than waited appends shows that
    /// appends were grouped.
    #[must_use]
    pub fn sync_count(&self) -> u64 {
        self.shared.syncs()
    }

    /// What tells how the log stands (ADR-051).
    #[must_use]
    pub fn gauge(&self) -> LogGauge {
        LogGauge(Arc::clone(&self.shared))
    }
}

impl Drop for GroupLog {
    fn drop(&mut self) {
        if self.shared.closed() {
            // A closed log's writer changes nothing more, but may still
            // wait on its disk: dropping does not wait for it.
            return;
        }
        self.shared.finish();
        if let Some(writer) = self.writer.take() {
            // The writer publishes its outcome before it exits; a join error
            // has nothing further to report from drop.
            let _joined = writer.join();
        }
    }
}
