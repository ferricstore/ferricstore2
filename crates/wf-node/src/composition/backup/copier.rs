//! Copies the node's log to its backup, up to where it is durable.

use std::sync::Arc;
use std::time::{Duration, Instant};

use wf_storage::backup::{BackupError, BackupLog};
use wf_storage::log::{GroupLog, GroupLogError};

use crate::composition::schedule::wall_ms;
use crate::composition::snapshot::Keep;

/// Bytes read and written at once.
const PIECE_BYTES: u64 = 8 * 1024 * 1024;

fn kept_segment(segment: u64, length: u64, closed: bool) -> u64 {
    if !closed && length == 0 {
        segment.saturating_sub(1)
    } else {
        segment
    }
}

/// The log on its way to the backup.
pub(super) struct Copier {
    from: Arc<GroupLog>,
    to: BackupLog,
    keep: Arc<Keep>,
    /// The segment and offset to go on from; `None` when what follows the
    /// backup is gone, until a base starts anew.
    at: Option<(u64, u64)>,
    /// The first segment the copy goes on from without a gap.
    first: u64,
    /// Whether a copy has ended in the segment gone on from.
    ended: bool,
    last: Instant,
    /// Reusable chunk buffer across segment copies.
    buffer: Vec<u8>,
}

fn unread(segment: u64, error: GroupLogError) -> BackupError {
    BackupError::Io(format!("log segment {segment}: {error}"))
}

impl Copier {
    pub(super) fn new(
        (from, to): (Arc<GroupLog>, BackupLog),
        keep: Arc<Keep>,
        at: Option<(u64, u64)>,
        first: u64,
    ) -> Self {
        match at {
            Some((segment, 0)) if segment > 0 => keep.needs(segment.saturating_sub(1)),
            Some((segment, _)) => keep.needs(segment),
            None => keep.nothing(),
        }
        Self {
            from,
            to,
            keep,
            at,
            first,
            ended: at.is_some_and(|(_, offset)| offset > 0),
            last: Instant::now(),
            buffer: Vec::new(),
        }
    }

    /// Whether the log goes on where the backup ends.
    pub(super) const fn goes_on(&self) -> bool {
        self.at.is_some()
    }

    /// How long ago the log was last copied.
    pub(super) fn since(&self) -> Duration {
        self.last.elapsed()
    }

    /// A base starts at `segment`: a copy that had ended goes on from there.
    pub(super) fn starts(&mut self, segment: u64) {
        if self.at.is_none() {
            self.at = Some((segment, 0));
            self.first = segment;
            self.ended = false;
        }
    }

    /// Whether the log from `segment` up to `end` is copied.
    pub(super) fn holds(&self, segment: u64, end: (u64, u64)) -> bool {
        self.first <= segment && self.at.is_some_and(|at| at >= end)
    }

    /// Copies everything durable now, and no more, so that the backup then
    /// is the node as it was at this moment. A segment the node removed before
    /// it was copied ends the copy, until the next base.
    pub(super) fn copy(&mut self) -> Result<(), BackupError> {
        let time = wall_ms();
        let (current, end) = self.from.durable_end();
        while let Some((segment, offset)) = self.at {
            let closed = segment < current;
            let length = if closed {
                self.from
                    .durable_length(segment)
                    .map_err(|error| unread(segment, error))?
            } else {
                Some(end)
            };
            let Some(length) = length else {
                tracing::warn!("log segment {segment} went before it was backed up");
                self.at = None;
                self.keep.nothing();
                return Ok(());
            };
            if !self.pieces(segment, offset, length)? {
                tracing::warn!("log segment {segment} went before it was backed up");
                self.at = None;
                self.keep.nothing();
                return Ok(());
            }
            if closed || !self.ended || offset < length {
                self.to.synced(segment, length, time, closed)?;
                // Kept until the next has real bytes: a restart compares
                // `segment - 1` while the current segment is still empty.
                self.keep.needs(kept_segment(segment, length, closed));
            }
            self.ended = !closed;
            if !closed {
                self.at = Some((segment, length));
                break;
            }
            self.at = segment.checked_add(1).map(|next| (next, 0));
        }
        self.last = Instant::now();
        Ok(())
    }

    fn pieces(&mut self, segment: u64, from: u64, to: u64) -> Result<bool, BackupError> {
        let mut offset = from;
        while offset < to {
            let length = to.saturating_sub(offset).min(PIECE_BYTES);
            let size = usize::try_from(length)
                .map_err(|_| BackupError::Io("a piece is too large".to_owned()))?;
            if self.buffer.len() < size {
                self.buffer.resize(size, 0);
            }
            let Some(slice) = self.buffer.get_mut(..size) else {
                return Err(BackupError::Io("a piece is too large".to_owned()));
            };
            let present = self
                .from
                .read_into(segment, offset, slice)
                .map_err(|error| unread(segment, error))?;
            if !present {
                return Ok(false);
            }
            self.to.append(segment, offset, slice)?;
            offset = offset.saturating_add(length);
        }
        Ok(true)
    }
}
