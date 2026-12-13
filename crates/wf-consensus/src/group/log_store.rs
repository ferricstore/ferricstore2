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

use openraft::OptionalSend;
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::type_config::alias::{EntryOf, LogIdOf, VoteOf};
use wf_ports::consensus::log::{ConsensusLog, ConsensusLogError, EntryBytes, EntryId};

use super::Config;
use super::codec;

/// The entry bytes a read for one member's request takes: entries are taken
/// until they reach it, the last one crossing it, at least one.
const REQUEST_BYTES: usize = 16 * 1024 * 1024;
/// Entries read from the log at a time while a request's budget lasts.
const READ_ENTRIES: u64 = 512;

fn failed(error: ConsensusLogError) -> io::Error {
    io::Error::other(error)
}

/// A group's log store, over the consensus log port; clones share the log.
#[derive(Clone)]
pub struct LogStore {
    log: Arc<dyn ConsensusLog>,
}

impl LogStore {
    /// The log store over `log`.
    #[must_use]
    pub fn new(log: Arc<dyn ConsensusLog>) -> Self {
        Self { log }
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

/// Decodes `chunk`'s entries into `read` while the bytes taken, `bytes`
/// before, are under [`REQUEST_BYTES`]; returns the bytes taken after.
fn taken(
    chunk: Vec<(EntryId, EntryBytes)>,
    (read, mut bytes): (&mut Vec<EntryOf<Config>>, usize),
) -> io::Result<usize> {
    for (id, entry) in chunk {
        if bytes >= REQUEST_BYTES {
            break;
        }
        bytes = bytes.saturating_add(entry.len());
        read.push(codec::decode(id, entry)?);
    }
    Ok(bytes)
}

impl LogStore {
    /// The entries in `range` from its start until they reach
    /// [`REQUEST_BYTES`], read [`READ_ENTRIES`] at a time; fewer where the
    /// log ends.
    fn budgeted(&self, range: Range<u64>) -> io::Result<Vec<EntryOf<Config>>> {
        let mut read = Vec::new();
        let mut bytes = 0_usize;
        let mut next = range.start;
        while next < range.end && bytes < REQUEST_BYTES {
            let upto = next.saturating_add(READ_ENTRIES).min(range.end);
            let chunk = self.log.entries(next..upto);
            let Some(last) = chunk.last().map(|(id, _)| id.index) else {
                break;
            };
            bytes = taken(chunk, (&mut read, bytes))?;
            // The log holds no more past a short chunk.
            if last.saturating_add(1) < upto {
                break;
            }
            next = upto;
        }
        Ok(read)
    }
}

// The port answers synchronously, so each method returns a ready future.
impl RaftLogReader<Config> for LogStore {
    fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> impl Future<Output = Result<Vec<EntryOf<Config>>, io::Error>> + Send {
        ready(
            self.log
                .entries(indexes(&range))
                .into_iter()
                .map(|(id, bytes)| codec::decode(id, bytes))
                .collect(),
        )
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
        ready(self.log.save_vote(&codec::vote_bytes(vote)).map_err(failed))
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
        ready(
            self.log
                .truncate_after(last.map(|log_id| log_id.index))
                .map_err(failed),
        )
    }

    fn purge(
        &mut self,
        log_id: LogIdOf<Config>,
    ) -> impl Future<Output = Result<(), io::Error>> + Send {
        ready(self.log.purge(codec::entry_id(&log_id)).map_err(failed))
    }
}
