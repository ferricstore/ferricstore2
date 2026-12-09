//! Error types for the group-committed log.

use std::fmt;

/// A refused open, append, wait, rotation or removal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GroupLogError {
    /// Storage could not be listed, read or opened, or a removal failed.
    Unavailable,
    /// A write, sync, truncation or segment creation failed; later appends
    /// are refused, and earlier appends that were not yet durable may or may
    /// not survive a reopen.
    Uncertain,
    /// A damaged block in a segment that recovery may not cut.
    Corrupt {
        /// The damaged segment.
        segment: u64,
        /// Offset of the first damaged block in it.
        offset: u64,
    },
    /// A segment between two present segments is missing.
    MissingSegment {
        /// The first missing segment.
        segment: u64,
    },
    /// A record or batch exceeds the limits, or the limits are unusable.
    TooLarge,
    /// A batch has no records.
    EmptyBatch,
    /// A removal named a segment after the current one.
    InvalidCheckpoint,
    /// The log is shutting down.
    Closed,
}

impl fmt::Display for GroupLogError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable => formatter.write_str("group log unavailable"),
            Self::Uncertain => formatter.write_str("group log write or sync failed"),
            Self::Corrupt { segment, offset } => {
                write!(
                    formatter,
                    "group log segment {segment} corrupt at byte {offset}"
                )
            }
            Self::MissingSegment { segment } => {
                write!(formatter, "group log segment {segment} is missing")
            }
            Self::TooLarge => formatter.write_str("record or batch exceeds the group log limits"),
            Self::EmptyBatch => formatter.write_str("group log batch has no records"),
            Self::InvalidCheckpoint => {
                formatter.write_str("group log checkpoint is after the current segment")
            }
            Self::Closed => formatter.write_str("group log is closed"),
        }
    }
}

impl std::error::Error for GroupLogError {}
