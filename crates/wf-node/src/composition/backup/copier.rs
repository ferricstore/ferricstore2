//! Copies the node's log to its backup, up to a mark: where it was durable at
//! a moment.

use std::sync::Arc;
use std::time::{Duration, Instant};

use wf_storage::backup::{BackupError, BackupLog, Reach};
use wf_storage::log::{GroupLog, GroupLogError};

use crate::composition::snapshot::Keep;

use super::source::Mark;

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
    /// Which entries of a member's log counted there.
    reach: Option<Reach>,
    /// The entry a member's log goes on from, by the lines since the last base:
    /// after a restart it may not hold its gap any more.
    from_entry: u64,
    last: Instant,
    /// Reusable chunk buffer across segment copies.
    buffer: Vec<u8>,
}

/// What a base that is being taken ends with when its log does.
pub(super) fn gone() -> BackupError {
    BackupError::Io("the log after a base went before it was copied".to_owned())
}

fn unread(segment: u64, error: GroupLogError) -> BackupError {
    BackupError::Io(format!("log segment {segment}: {error}"))
}

impl Copier {
    pub(super) fn new(
        (from, to): (Arc<GroupLog>, BackupLog),
        keep: Arc<Keep>,
        at: Option<(u64, u64)>,
        (first, from_entry): (u64, u64),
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
            reach: None,
            from_entry,
            last: Instant::now(),
            buffer: Vec::new(),
        }
    }

    /// Whether the log goes on where the backup ends.
    pub(super) const fn goes_on(&self) -> bool {
        self.at.is_some()
    }

    /// The entry a member's log goes on from without a gap, as far as it is
    /// copied; 0 for a lone node's.
    pub(super) const fn from(&self) -> u64 {
        self.from_entry
    }

    /// How long ago the log was last copied.
    pub(super) fn since(&self) -> Duration {
        self.last.elapsed()
    }

    /// A copy that was due could not be made: the next is due as if it was.
    pub(super) fn passed(&mut self) {
        self.last = Instant::now();
    }

    /// A base starts at `segment`: a copy that had ended goes on from there.
    pub(super) fn starts(&mut self, segment: u64) {
        if self.at.is_none() {
            self.at = Some((segment, 0));
            self.first = segment;
            self.ended = false;
        }
    }

    /// That the log of a base that starts at `segment` is copied up to `end`.
    pub(super) fn holds(&self, segment: u64, end: (u64, u64)) -> Result<(), BackupError> {
        if self.first <= segment && self.at.is_some_and(|at| at >= end) {
            return Ok(());
        }
        Err(gone())
    }

    /// Copies everything up to `mark`, and no more, so that the backup then
    /// is the node as it was at that moment. A segment the node removed before
    /// it was copied ends the copy, until the next base.
    pub(super) fn copy(&mut self, mark: &Mark) -> Result<(), BackupError> {
        let time = mark.time;
        let (current, end) = mark.end;
        let reach = mark.reach.map(|reach| Reach {
            from: reach.from.max(self.from_entry),
            ..reach
        });
        self.from_entry = reach.map_or(self.from_entry, |reach| reach.from);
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
            if closed || !self.ended || offset < length || self.reach != reach {
                match reach.filter(|_| !closed) {
                    Some(reach) => self.to.reached(segment, length, time, reach)?,
                    None => self.to.synced(segment, length, time, closed)?,
                }
                self.reach = reach;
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
