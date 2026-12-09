//! The group log's single writer thread.
//!
//! Appenders queue items under one lock and wake the writer; while the queued
//! records hold the byte limit or more, an appender waits for the writer to
//! take them (ADR-017). The writer takes everything queued and handles it in
//! order: consecutive batches are written with one write and one sync, a
//! rotation starts a new segment after the earlier batches are durable, and
//! a removal deletes segments before a checkpoint. After each step it
//! publishes the last sequence handled; waiters block on that. A failed
//! write, sync or segment creation is published once and stops the writer,
//! and later appends are refused. A failed removal is reported to its caller
//! only: the extra segments are still valid.
//!
//! Dropping the log lets the writer handle what is queued, give back the
//! space set aside after the appends, then stop. Closing it (its owner
//! stopping) is final at once: queued items are dropped unwritten,
//! appenders and waiters are refused, and the writer stops before its next
//! write, rotation or removal; only a write already under way finishes.

mod shared;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread::JoinHandle;

pub(super) use shared::{Item, Shared};

use super::GroupLogError;
use super::block::{self, Scratch};
use super::record::Batch;
use super::storage::{SegmentStorage, SegmentWriter};

/// Largest retained item/batch vector capacity across rounds.
const MAX_RETAINED_ITEMS: usize = 4096;

/// The writer thread's view of the segments and reusable per-round buffers.
pub(super) struct Writer {
    pub(super) storage: Arc<dyn SegmentStorage>,
    pub(super) current: Box<dyn SegmentWriter>,
    pub(super) segment: u64,
    pub(super) length: u64,
    pub(super) oldest: u64,
    pub(super) max_block_bytes: usize,
    pub(super) max_segment_bytes: u64,
    pub(super) _held: Box<dyn Send>,
    pub(super) inbox: Vec<(u64, Item)>,
    pub(super) pending: Vec<Batch>,
    pub(super) sequences: Vec<u64>,
    pub(super) scratch: Scratch,
}

impl Writer {
    fn rotate(&mut self, shared: &Shared) -> Result<u64, GroupLogError> {
        shared.open()?;
        let next = self
            .segment
            .checked_add(1)
            .ok_or(GroupLogError::Uncertain)?;
        self.current.seal().map_err(|_| GroupLogError::Uncertain)?;
        self.current = self
            .storage
            .create(next)
            .map_err(|_| GroupLogError::Uncertain)?;
        self.segment = next;
        self.length = 0;
        shared.segment.store(next, Ordering::Relaxed);
        Ok(next)
    }

    /// Writes `self.pending` (appended as `self.sequences`) and syncs them.
    fn write(&mut self, shared: &Shared) -> Result<(), GroupLogError> {
        shared.open()?;
        let added = {
            let encoded = block::encode_into(
                &self.pending,
                self.max_block_bytes,
                self.length,
                &mut self.scratch,
            )?;
            let added = u64::try_from(encoded.len()).map_err(|_| GroupLogError::TooLarge)?;
            let grown = self
                .length
                .checked_add(added)
                .ok_or(GroupLogError::TooLarge)?;
            if self.length > 0 && grown > self.max_segment_bytes {
                None
            } else {
                encoded
                    .write_to(self.current.as_mut())
                    .map_err(|_| GroupLogError::Uncertain)?;
                Some(added)
            }
        };
        let added = if let Some(added) = added {
            added
        } else {
            self.rotate(shared)?;
            let encoded =
                block::encode_into(&self.pending, self.max_block_bytes, 0, &mut self.scratch)?;
            let added = u64::try_from(encoded.len()).map_err(|_| GroupLogError::TooLarge)?;
            encoded
                .write_to(self.current.as_mut())
                .map_err(|_| GroupLogError::Uncertain)?;
            added
        };
        shared.open()?; // Closed meanwhile: never acknowledged, so no sync.
        self.current.sync().map_err(|_| GroupLogError::Uncertain)?;
        shared.positions.record(
            &self.sequences,
            &self.scratch.placed,
            (self.segment, self.length),
        );
        self.length = self
            .length
            .checked_add(added)
            .ok_or(GroupLogError::Uncertain)?;
        shared.syncs.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn remove_before(&mut self, shared: &Shared, before: u64) -> Result<u64, GroupLogError> {
        if before > self.segment {
            return Err(GroupLogError::InvalidCheckpoint);
        }
        while self.oldest < before {
            shared.open()?;
            self.storage
                .remove(self.oldest)
                .map_err(|_| GroupLogError::Unavailable)?;
            self.oldest = self
                .oldest
                .checked_add(1)
                .ok_or(GroupLogError::Unavailable)?;
        }
        Ok(before)
    }

    /// Writes queued batches, if any, publishes durability immediately, and
    /// then drops the flushed batch buffers after waiters are woken.
    fn flush(&mut self, shared: &Shared, last: u64) -> Result<(), GroupLogError> {
        if self.pending.is_empty() {
            return Ok(());
        }
        self.write(shared)?;
        shared.publish(last, None);
        self.pending.clear();
        self.sequences.clear();
        if self.pending.capacity() > MAX_RETAINED_ITEMS {
            self.pending.shrink_to(MAX_RETAINED_ITEMS);
        }
        if self.sequences.capacity() > MAX_RETAINED_ITEMS {
            self.sequences.shrink_to(MAX_RETAINED_ITEMS);
        }
        self.scratch.reset();
        Ok(())
    }

    /// Handles one round of queued items in `self.inbox` in order.
    fn handle(&mut self, shared: &Shared) -> Result<(), GroupLogError> {
        let mut inbox = std::mem::take(&mut self.inbox);
        let result = self.handle_inbox(shared, &mut inbox);
        if inbox.capacity() > MAX_RETAINED_ITEMS {
            inbox.shrink_to(MAX_RETAINED_ITEMS);
        }
        self.inbox = inbox;
        result
    }

    fn handle_inbox(
        &mut self,
        shared: &Shared,
        inbox: &mut Vec<(u64, Item)>,
    ) -> Result<(), GroupLogError> {
        let mut last = 0;
        for (sequence, item) in inbox.drain(..) {
            let outcome = match item {
                Item::Batch(batch) => {
                    self.pending.push(batch);
                    self.sequences.push(sequence);
                    last = sequence;
                    continue;
                }
                Item::Rotate => {
                    self.flush(shared, last)?;
                    Ok(self.rotate(shared)?)
                }
                Item::RemoveBefore(before) => {
                    self.flush(shared, last)?;
                    self.remove_before(shared, before)
                }
            };
            shared.publish(sequence, Some(outcome));
        }
        self.flush(shared, last)
    }
}

/// Starts the writer thread, which owns the segments until the log closes.
pub(super) fn spawn(shared: Arc<Shared>, writer: Writer) -> Result<JoinHandle<()>, GroupLogError> {
    std::thread::Builder::new()
        .name("wf-group-log".into())
        .spawn(move || run(&shared, writer))
        .map_err(|_| GroupLogError::Unavailable)
}

fn run(shared: &Shared, mut writer: Writer) {
    loop {
        let closing = shared.take(&mut writer.inbox);
        if let Err(failure) = writer.handle(shared) {
            shared.fail(failure);
            return;
        }
        if closing {
            if shared.open().is_ok() {
                let _sealed = writer.current.seal();
            }
            return;
        }
    }
}
