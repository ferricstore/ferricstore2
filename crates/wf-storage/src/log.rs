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

pub use entries::{Durable, EntryBytes, EntryId, EntryLog, EntryLogError, ReadFailed};
pub(crate) use group::stream_whole_blocks;
pub use group::{
    DirectoryStorage, GroupLog, GroupLogError, GroupLogLimits, Recovered, Replayed, SegmentStorage,
    SegmentWriter,
};
pub use store::RedbLogStore;
