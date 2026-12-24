//! Log boundary for `wf-storage`.
//!
//! Scoped synchronous durability, without consensus or state-machine apply.

mod entries;
mod format;
mod group;
mod install;
mod purge;
mod read;
mod recovery;
mod store;
mod write;

pub(crate) use entries::Committed;
pub use entries::{
    Durable, EntryBytes, EntryId, EntryLog, EntryLogError, Floor, ReadFailed,
    WINDOW_BYTES as ENTRY_WINDOW_BYTES,
};
pub use group::{
    DirectoryStorage, GroupLog, GroupLogError, GroupLogLimits, LogGauge, LogReading, Recovered,
    Replayed, SYNC_BOUNDS_NS, SegmentStorage, SegmentWriter, SyncTimes,
};
pub(crate) use group::{stream_records, stream_whole_blocks};
pub use store::RedbLogStore;
