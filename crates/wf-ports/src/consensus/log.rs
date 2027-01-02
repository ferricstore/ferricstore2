//! The consensus log port (ADR-018): a log of identified entries with a
//! durable vote, suffix truncation and prefix purge, in consensus-neutral
//! types. `wf-storage` implements it; `wf-consensus` adapts it to its Raft
//! library; `wf-node` wires the two.

mod bytes;
#[cfg(test)]
mod tests;

use std::fmt;
use std::ops::Range;

pub use bytes::{CommittedProposal, EntryBytes};

/// An entry's identity: the term and node of the leader that wrote it, and
/// its index.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EntryId {
    /// Leader term.
    pub term: u64,
    /// Leader node.
    pub node: u64,
    /// Position in the log.
    pub index: u64,
}

/// A refused or failed log operation, with the storage's description.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConsensusLogError {
    message: String,
}

impl ConsensusLogError {
    /// An error with this description.
    #[must_use]
    pub const fn new(message: String) -> Self {
        Self { message }
    }
}

impl fmt::Display for ConsensusLogError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for ConsensusLogError {}

/// Called once with the outcome of an append's sync.
pub type Durable = Box<dyn FnOnce(Result<(), ConsensusLogError>) + Send>;

/// An entry's id and bytes.
pub type Entry = (EntryId, EntryBytes);

/// A read that stopped at an entry the log keeps but could not read back
/// (its storage failed, or holds other bytes than were written): never a
/// short answer in its place, so a reader does not take the entries that
/// follow for the end of the log.
#[derive(Clone, PartialEq, Eq)]
pub struct ReadFailed {
    /// The entries read before it, in order; none when the first entry
    /// asked for could not be read. A reader that may take less than it
    /// asked for (a replication request) can use them.
    pub prefix: Vec<Entry>,
    /// What went wrong, naming the entry.
    pub error: ConsensusLogError,
}

impl fmt::Debug for ReadFailed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The entries read are not listed: a request's can be megabytes.
        formatter
            .debug_struct("ReadFailed")
            .field("entries_read", &self.prefix.len())
            .field("error", &self.error)
            .finish()
    }
}

impl fmt::Display for ReadFailed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.error, formatter)
    }
}

impl std::error::Error for ReadFailed {}

/// A durable log of identified entries.
pub trait ConsensusLog: Send + Sync {
    /// The last purged id and the last entry's id (the purged one when no
    /// entry is kept).
    fn bounds(&self) -> (Option<EntryId>, Option<EntryId>);

    /// The last saved vote.
    fn vote(&self) -> Option<Vec<u8>>;

    /// Saves `vote`; returns once durable.
    ///
    /// # Errors
    /// The storage's refusal or failure.
    fn save_vote(&self, vote: &[u8]) -> Result<(), ConsensusLogError>;

    /// Whether the member keeping this log may vote: it settled into a new
    /// group, or caught up after it lost its log (ADR-019). A log whose
    /// storage was lost lost this mark with it.
    fn voter(&self) -> bool;

    /// Marks that the member keeping this log may vote; returns once
    /// durable.
    ///
    /// # Errors
    /// The storage's refusal or failure.
    fn save_voter(&self) -> Result<(), ConsensusLogError>;

    /// Appends entries that follow the last one (or replace a suffix from an
    /// index already held); readers see them at once and `done` is called
    /// once they are durable. The log keeps each entry's bytes shared, so
    /// a reader gets the allocation the appender gave.
    ///
    /// # Errors
    /// A gap, or the storage's refusal; `done` is then not called.
    fn append(&self, entries: Vec<Entry>, done: Durable) -> Result<(), ConsensusLogError>;

    /// The kept entries with indexes in `range`, in order. A range that
    /// reaches past the last entry or before the first kept one answers
    /// the entries kept: that is a short answer, not a failure.
    ///
    /// # Errors
    /// [`ReadFailed`] when an entry the log keeps in `range` cannot be
    /// read back, with the entries before it.
    fn entries(&self, range: Range<u64>) -> Result<Vec<Entry>, ReadFailed>;

    /// Like [`Self::entries`], stopping once the returned entries' byte
    /// lengths reach `max_bytes` (taking at least one entry when `range` is
    /// non-empty, with the last entry allowed to cross `max_bytes`); an
    /// entry past that point is not read, so it cannot fail the read.
    ///
    /// # Errors
    /// [`ReadFailed`] when an entry the read takes cannot be read back.
    fn entries_budgeted(
        &self,
        range: Range<u64>,
        max_bytes: usize,
    ) -> Result<Vec<Entry>, ReadFailed> {
        let (entries, failure) = match self.entries(range) {
            Ok(entries) => (entries, None),
            Err(ReadFailed { prefix, error }) => (prefix, Some(error)),
        };
        let mut read = Vec::new();
        let mut bytes = 0_usize;
        for (id, entry) in entries {
            if !read.is_empty() && bytes >= max_bytes {
                return Ok(read);
            }
            bytes = bytes.saturating_add(entry.len());
            read.push((id, entry));
        }
        match failure {
            // The entry that failed would have been past the budget.
            Some(_) if !read.is_empty() && bytes >= max_bytes => Ok(read),
            Some(error) => Err(ReadFailed {
                prefix: read,
                error,
            }),
            None => Ok(read),
        }
    }

    /// Like [`Self::entries`], substituting `stub` for any entry from `node`
    /// whose bytes begin with `stub`, allowing the log to avoid cloning
    /// stored payloads or reading evicted entries back from disk.
    /// Implementations may return the full entry instead.
    ///
    /// # Errors
    /// [`ReadFailed`] when an entry that is not substituted cannot be read
    /// back.
    fn entries_substituting(
        &self,
        range: Range<u64>,
        node: u64,
        stub: &EntryBytes,
    ) -> Result<Vec<Entry>, ReadFailed> {
        let _ = (node, stub);
        self.entries(range)
    }

    /// Drops every entry after index `after` (all with `None`); returns once
    /// durable.
    ///
    /// # Errors
    /// The storage's refusal or failure.
    fn truncate_after(&self, after: Option<u64>) -> Result<(), ConsensusLogError>;

    /// Drops the entries up to `upto` at once, in order with every later
    /// change; it need not be durable when it returns (a restart before it
    /// is may find those entries again), so it never holds the caller on
    /// the disk.
    ///
    /// # Errors
    /// The storage's refusal or failure.
    fn purge(&self, upto: EntryId) -> Result<(), ConsensusLogError>;

    /// Closes the log as its member stops: from now on every change is
    /// refused and changes nothing, and a change still waiting on its disk
    /// is refused at once, so work still in flight leaves the storage as it
    /// was for whatever opens it next. A change refused this way was never
    /// reported durable, though it may still reach the disk. Reading goes
    /// on.
    fn close(&self);
}

/// Called once a machine applied what it was given, or failed to.
pub type Applied = Box<dyn FnOnce(Result<(), ConsensusLogError>) + Send>;

/// Called once with what a machine that leads answers a question another
/// member passed on, or `None` when it does not lead: nothing was done then.
pub type Told = Box<dyn FnOnce(Option<Vec<u8>>) + Send>;

/// The replicated state a group's committed entries change (ADR-018): the
/// consensus adapter hands it other members' proposals in commit order, and
/// tells it when this member starts and stops leading, one after the other:
/// [`Self::promote`] and [`Self::demote`] are never called at once.
pub trait ReplicatedMachine: Send + Sync {
    /// Applies committed proposals in order; `done` once applied.
    fn apply(&self, proposals: Vec<CommittedProposal>, done: Applied);

    /// This member leads from now on, with every earlier entry applied;
    /// `done` once it serves.
    fn promote(&self, done: Applied);

    /// This member does not lead: called on every change of what it knows
    /// while it does not, so it does nothing when already following. A promotion
    /// that has not ended is undone: its `done` is called, and it does not serve.
    fn demote(&self);

    /// Whether the machine, demoted, decides nothing more: each round it
    /// decided while it served was handed on. A member asks before it hands
    /// leadership on (ADR-020), which a round that comes later is lost to. One
    /// that decides nothing after [`Self::demote`] returns need not say.
    fn quiet(&self) -> bool {
        true
    }

    /// Starts capturing the machine as it is now, every proposal handed to
    /// [`Self::apply`] included, and calls `done` with the capture, which
    /// writes it out ([`Capture::write_to`]); `false`, without calling
    /// `done`, while the machine serves as the leader's (its state may hold
    /// rounds not yet committed).
    fn snapshot(&self, done: Captured) -> bool;

    /// Replaces the machine's state with the one `snapshot` holds, as a
    /// capture wrote it, reading it as it goes; `done` once it holds it.
    /// The new state takes effect only once the whole of `snapshot` was
    /// read and checked; a read error leaves the machine as it was.
    fn install(&self, snapshot: Box<dyn SnapshotSource>, done: Applied);

    /// Answers `question`, a command in the machine's own words that a member
    /// that does not lead passed on (ADR-064); `told` once it is decided and
    /// committed. A machine that takes none says it does not lead.
    fn asked(&self, _question: Vec<u8>, told: Told) {
        told(None);
    }
}

/// Where a capture is written (ADR-022): bytes, and parts a store may keep
/// apart from the snapshot so later snapshots name them again instead of
/// writing them; whoever reads the snapshot gets each part's bytes in its
/// place. A store that keeps no parts writes them in place and names none
/// again.
pub trait SnapshotWrite: std::io::Write {
    /// Writes `bytes` in place as a part; returns the id a later snapshot
    /// names it again by, or `None` when the store keeps no parts.
    ///
    /// # Errors
    /// The storage's failure.
    fn part(&mut self, bytes: &[u8]) -> std::io::Result<Option<u64>> {
        self.write_all(bytes)?;
        Ok(None)
    }

    /// Names part `id`, which an earlier snapshot wrote, in place; `false`
    /// when the store no longer keeps it.
    ///
    /// # Errors
    /// The storage's failure.
    fn reuse(&mut self, _id: u64) -> std::io::Result<bool> {
        Ok(false)
    }
}

/// A machine captured at one position, written out once.
pub trait Capture: Send {
    /// Writes the capture to `out`, a part at a time, so the whole machine
    /// is never in memory at once.
    ///
    /// # Errors
    /// A part that cannot be captured, and `out`'s failures.
    fn write_to(&mut self, out: &mut dyn SnapshotWrite) -> Result<(), ConsensusLogError>;

    /// Called once `out` finished and became visible to the store (ADR-022):
    /// a capture dropped without this call knows its parts were not kept and
    /// may forget them.
    fn committed(self: Box<Self>) {}
}

/// Called once with a machine's capture, or why it failed.
pub type Captured = Box<dyn FnOnce(Result<Box<dyn Capture>, ConsensusLogError>) + Send>;

/// A snapshot being written; nothing is visible until it is finished.
pub trait SnapshotSink: SnapshotWrite + Send {
    /// Makes what was written durable as a finished snapshot, not yet the
    /// newest ([`SnapshotStore::adopt`]); returns its length in bytes.
    ///
    /// # Errors
    /// The storage's refusal or failure; the snapshot is then dropped.
    fn finish(self: Box<Self>) -> Result<u64, ConsensusLogError>;
}

/// A finished snapshot being read. Its bytes are checked as they are read:
/// the read that reaches its end fails when they differ from what was
/// written.
pub trait SnapshotSource: std::io::Read + Send {
    /// Its length in bytes.
    fn length(&self) -> u64;
}

/// Durable snapshots of a group's machine, written and read as streams.
pub trait SnapshotStore: Send + Sync {
    /// Whether this store's calls, and the reads and writes of its
    /// snapshots, may block the thread on I/O, as a file store's do. A
    /// member runs its snapshot work for such a store on a blocking thread;
    /// one in memory answers false, and the member then runs that work on
    /// the task that asks, as a simulation running on one thread needs
    /// (ADR-041).
    fn blocks(&self) -> bool {
        true
    }

    /// Starts writing snapshot `id` (its last log index).
    ///
    /// # Errors
    /// The storage's refusal or failure.
    fn create(&self, id: u64) -> Result<Box<dyn SnapshotSink>, ConsensusLogError>;

    /// Makes finished snapshot `id` the newest and removes every other
    /// snapshot; readers already open keep reading theirs.
    ///
    /// # Errors
    /// The storage's refusal or failure, or no finished snapshot `id`.
    fn adopt(&self, id: u64) -> Result<(), ConsensusLogError>;

    /// The newest adopted snapshot's id, if any.
    ///
    /// # Errors
    /// The storage's refusal or failure.
    fn newest(&self) -> Result<Option<u64>, ConsensusLogError>;

    /// Opens finished snapshot `id`, adopted or not.
    ///
    /// # Errors
    /// The storage's refusal or failure, or no finished snapshot `id`.
    fn open(&self, id: u64) -> Result<Box<dyn SnapshotSource>, ConsensusLogError>;

    /// Opens finished snapshot `id` as stored, for a member that holds
    /// copies of its parts `held` (ADR-023): [`parted`] items, each part not
    /// held with its bytes. `None` when the store keeps no parts.
    ///
    /// # Errors
    /// The storage's refusal or failure, or no finished snapshot `id`.
    fn open_parted(
        &self,
        _id: u64,
        _held: &[u64],
    ) -> Result<Option<Box<dyn SnapshotSource>>, ConsensusLogError> {
        Ok(None)
    }

    /// Closes the store as its member stops: from now on, creating,
    /// finishing and adopting a snapshot are refused and change nothing,
    /// so work still in flight leaves the storage as it was for whatever
    /// opens it next. Reading goes on.
    fn close(&self);
}

/// A snapshot as stored, sent to a member that holds copies of some of its
/// parts (ADR-023): a run of items, each a tag and what it carries.
pub mod parted {
    /// Inline bytes: a `u32` length, then the bytes.
    pub const INLINE: u8 = 0;
    /// A part the receiver holds a copy of: its `u64` id.
    pub const HELD: u8 = 1;
    /// A part the receiver does not hold: its `u64` id, a `u64` length,
    /// then its bytes.
    pub const PART: u8 = 2;
}
