//! Why the queue node did not open or could not snapshot.

use std::fmt;

use wf_consensus::group::MemberError;
use wf_storage::log::GroupLogError;
use wf_storage::snapshot::files::SnapshotError;

/// Why the node did not open.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NodeError {
    /// The shard count is 0 or above 1024.
    InvalidShards,
    /// The group log refused to open.
    Log(GroupLogError),
    /// A logged change at this position does not replay.
    Replay {
        /// Position among the recovered records.
        record: usize,
    },
    /// A runtime thread did not start.
    Thread,
    /// Snapshot storage refused a read, write or removal.
    Snapshot(SnapshotError),
    /// A snapshot body or shard image does not decode.
    SnapshotImage,
    /// A shard of the loaded snapshot never logged its marker, so the log
    /// does not match the snapshot.
    MissingMarker {
        /// The shard, under the snapshot's shard count.
        shard: u16,
    },
    /// A shard did not capture its records for a snapshot.
    Capture,
    /// The node is stopping.
    Stopped,
    /// A restore into the data directory did not finish (ADR-049).
    Restoring,
    /// The data directory is not one this node may open, and why (ADR-052).
    Directory(String),
    /// The cold files of finished Flows could not be opened or tidied
    /// (ADR-016).
    Cold,
    /// The archive of finished Flows did not start, and why (ADR-068).
    Archive(String),
    /// A replicated group's log or member refused to start, or the request
    /// is not one a replicated node serves yet (ADR-018).
    Group(&'static str),
    /// The replicated group's member did not start, and why (ADR-018).
    Member(MemberError),
    /// A replicated group's store did not open (ADR-018).
    Store {
        /// Which store: the entry log or the snapshot files.
        store: &'static str,
        /// Why, naming the path where the storage said so.
        why: String,
    },
}

impl fmt::Display for NodeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidShards => formatter.write_str("shard count must be 1 through 1024"),
            Self::Log(error) => write!(formatter, "group log: {error}"),
            Self::Replay { record } => write!(formatter, "logged change {record} does not replay"),
            Self::Restoring => formatter.write_str(
                "a restore into this data directory did not finish: empty it and restore again",
            ),
            Self::Directory(why) => formatter.write_str(why),
            Self::Thread => formatter.write_str("a runtime thread did not start"),
            Self::Snapshot(error) => write!(formatter, "snapshot: {error}"),
            Self::SnapshotImage => formatter.write_str("a snapshot does not decode"),
            Self::MissingMarker { shard } => {
                write!(formatter, "the log lacks shard {shard}'s snapshot marker")
            }
            Self::Capture => formatter.write_str("a shard did not capture its snapshot"),
            Self::Stopped => formatter.write_str("the node is stopping"),
            Self::Cold => formatter.write_str("cold files of finished Flows refused to open"),
            Self::Archive(why) => write!(formatter, "archive: {why}"),
            Self::Group(problem) => write!(formatter, "replicated group: {problem}"),
            Self::Member(error) => write!(formatter, "replicated group: {error}"),
            Self::Store { store, why } => {
                write!(formatter, "replicated group: {store} did not open: {why}")
            }
        }
    }
}

impl std::error::Error for NodeError {}

impl From<GroupLogError> for NodeError {
    fn from(error: GroupLogError) -> Self {
        Self::Log(error)
    }
}

impl From<SnapshotError> for NodeError {
    fn from(error: SnapshotError) -> Self {
        Self::Snapshot(error)
    }
}
