//! The consensus log port as `OpenRaft`'s log store: appends report durability through
//! `OpenRaft`'s flush callback from the entry log's notifier thread; votes and
//! truncations return once durable, purges once in order (ADR-018). A read
//! for a member's request ends at [`REQUEST_BYTES`], so the request stays
//! bounded however large its rounds.

use std::fmt::Debug;
use std::future::{Future, ready};
use std::io;
use std::ops::{Bound, Range, RangeBounds};
use std::sync::Arc;

use futures_util::Stream;
use openraft::OptionalSend;
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::type_config::alias::{EntryOf, LogIdOf, VoteOf};
use wf_ports::consensus::log::{ConsensusLog, ConsensusLogError, Entry, EntryBytes, ReadFailed};

use super::Config;
use super::codec;
use super::snapshot::aside;

/// The entry bytes a read for one member's request takes: entries are taken
/// until they reach it, the last one crossing it, at least one.
const REQUEST_BYTES: usize = 4 * 1024 * 1024;

fn failed(error: ConsensusLogError) -> io::Error {
    io::Error::other(error)
}

/// A read's entries, and the failure that ended it if one did: an entry the
/// log keeps could not be read back. A read is short for no other reason
/// than that its range reaches past the log or its byte budget ends it, so
/// every reader below tells the failure from the end of the log.
fn split(answer: Result<Vec<Entry>, ReadFailed>) -> (Vec<Entry>, Option<io::Error>) {
    match answer {
        Ok(entries) => (entries, None),
        Err(ReadFailed { prefix, error }) => (prefix, Some(failed(error))),
    }
}

fn decoded(entries: Vec<Entry>) -> io::Result<Vec<EntryOf<Config>>> {
    entries
        .into_iter()
        .map(|(id, bytes)| codec::decode(id, bytes))
        .collect()
}

/// A group's log store, over the consensus log port; clones share the log.
#[derive(Clone)]
pub struct LogStore {
    log: Arc<dyn ConsensusLog>,
    /// When set for a running member (`(node_id, stub)` where `stub` is
    /// `[NORMAL, own_epoch_be]`), [`RaftLogReader::entries_stream`] (used only
    /// by the state machine apply reader) substitutes `stub` for entries this
    /// process already applied locally, avoiding payload clones and evicted
    /// cold-block reads.
    own: Option<(u64, EntryBytes)>,
    /// Whether durable log calls (`save_vote`, `truncate_after`) block on disk
    /// I/O and should run on `spawn_blocking` (false in single-threaded
    /// deterministic simulations, ADR-041).
    blocks: bool,
}

impl LogStore {
    /// The log store over `log`, returning full entries on every read path.
    #[must_use]
    pub fn new(log: Arc<dyn ConsensusLog>) -> Self {
        Self {
            log,
            own: None,
            blocks: true,
        }
    }

    /// The log store for running member `node` in process epoch `epoch`.
    #[must_use]
    pub(super) fn for_member(
        log: Arc<dyn ConsensusLog>,
        node: u64,
        epoch: u64,
        blocks: bool,
    ) -> Self {
        let stub = codec::normal(&[&epoch.to_be_bytes()]);
        Self {
            log,
            own: Some((node, stub)),
            blocks,
        }
    }
}

fn indexes(range: &impl RangeBounds<u64>) -> Range<u64> {
    let start = match range.start_bound() {
        Bound::Included(start) => *start,
        Bound::Excluded(start) => start.saturating_add(1),
        Bound::Unbounded => 0,
    };
    let end = match range.end_bound() {
        Bound::Included(end) => end.saturating_add(1),
        Bound::Excluded(end) => *end,
        Bound::Unbounded => u64::MAX,
    };
    start..end
}

impl LogStore {
    fn append_now(
        &self,
        entries: impl IntoIterator<Item = EntryOf<Config>>,
        callback: IOFlushed<Config>,
    ) -> Result<(), io::Error> {
        let encoded = entries
            .into_iter()
            .map(|entry| Ok((codec::entry_id(&entry.log_id), codec::encode(&entry)?)))
            .collect::<io::Result<Vec<_>>>()?;
        self.log
            .append(
                encoded,
                Box::new(move |durable| callback.io_completed(durable.map_err(io::Error::other))),
            )
            .map_err(failed)
    }
}

impl LogStore {
    /// The entries in `range` from its start until they reach
    /// [`REQUEST_BYTES`], read in a single shared lock acquisition. A request
    /// may be answered with less than it asked for (`OpenRaft` asks again
    /// from the entry after the last): when an entry cannot be read back,
    /// the entries before it. A read that got none fails, so the request is
    /// not answered with an empty read, which says the log ends there.
    fn budgeted(&self, range: Range<u64>) -> io::Result<Vec<EntryOf<Config>>> {
        match split(self.log.entries_budgeted(range, REQUEST_BYTES)) {
            (entries, Some(failure)) if entries.is_empty() => Err(failure),
            (entries, _) => decoded(entries),
        }
    }
}

// The port answers synchronously, so each method returns a ready future.
impl RaftLogReader<Config> for LogStore {
    fn entries_stream<RB>(
        &mut self,
        range: RB,
    ) -> impl Future<Output = impl Stream<Item = Result<EntryOf<Config>, io::Error>> + OptionalSend> + Send
    where
        RB: RangeBounds<u64> + Clone + Debug + OptionalSend,
    {
        let (entries, failure) = split(match &self.own {
            Some((node, stub)) => self.log.entries_substituting(indexes(&range), *node, stub),
            None => self.log.entries(indexes(&range)),
        });
        // The stream ends with the failure, at the first entry that cannot
        // be read: the entries before it are the member's to apply, and
        // whoever takes the stream's end for the log's end stops at the
        // error instead.
        ready(futures_util::stream::iter(
            entries
                .into_iter()
                .map(|(id, bytes)| codec::decode(id, bytes))
                .chain(failure.map(Err)),
        ))
    }

    fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> impl Future<Output = Result<Vec<EntryOf<Config>>, io::Error>> + Send {
        ready(match split(self.log.entries(indexes(&range))) {
            (_, Some(failure)) => Err(failure),
            (entries, None) => decoded(entries),
        })
    }

    fn limited_get_log_entries(
        &mut self,
        start: u64,
        end: u64,
    ) -> impl Future<Output = Result<Vec<EntryOf<Config>>, io::Error>> + Send {
        ready(self.budgeted(start..end))
    }

    fn read_vote(
        &mut self,
    ) -> impl Future<Output = Result<Option<VoteOf<Config>>, io::Error>> + Send {
        ready(self.log.vote().as_deref().map(codec::vote).transpose())
    }
}

impl RaftLogStorage<Config> for LogStore {
    type LogReader = Self;

    fn get_log_state(
        &mut self,
    ) -> impl Future<Output = Result<LogState<Config>, io::Error>> + Send {
        let (purged, last) = self.log.bounds();
        ready(Ok(LogState {
            last_purged_log_id: purged.map(codec::log_id),
            last_log_id: last.map(codec::log_id),
        }))
    }

    fn get_log_reader(&mut self) -> impl Future<Output = Self::LogReader> + Send {
        ready(self.clone())
    }

    fn save_vote(
        &mut self,
        vote: &VoteOf<Config>,
    ) -> impl Future<Output = Result<(), io::Error>> + Send {
        let log = Arc::clone(&self.log);
        let bytes = codec::vote_bytes(vote);
        let blocks = self.blocks;
        async move { aside(blocks, move || log.save_vote(&bytes).map_err(failed)).await }
    }

    fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<Config>,
    ) -> impl Future<Output = Result<(), io::Error>> + Send
    where
        I: IntoIterator<Item = EntryOf<Config>> + OptionalSend,
    {
        ready(self.append_now(entries, callback))
    }

    fn truncate_after(
        &mut self,
        last: Option<LogIdOf<Config>>,
    ) -> impl Future<Output = Result<(), io::Error>> + Send {
        let log = Arc::clone(&self.log);
        let after = last.map(|log_id| log_id.index);
        let blocks = self.blocks;
        async move { aside(blocks, move || log.truncate_after(after).map_err(failed)).await }
    }

    fn purge(
        &mut self,
        log_id: LogIdOf<Config>,
    ) -> impl Future<Output = Result<(), io::Error>> + Send {
        ready(self.log.purge(codec::entry_id(&log_id)).map_err(failed))
    }
}

#[cfg(test)]
mod tests;
