//! Where a shard round's changes go (ADR-018): the node's own group log,
//! whose completer releases the round's replies after the sync, or a
//! replicated group's proposer, which releases them after the commit. A
//! round without changes waits for the shard's earlier rounds either way; a
//! claim that took nothing and changed nothing does not, as long as nothing
//! was lost (ADR-065).

mod backlog;
mod codec;
mod group;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use wf_application::commands::queue::ServiceError;
use wf_consensus::group::{Proposal, Proposer};
use wf_storage::log::{GroupLog, GroupLogError};

use super::super::completer::{Completion, Finish, GroupCompletion, ShardSeq};
use super::command::{self, Logged, RoundLog};
pub(crate) use backlog::Backlog;
pub(crate) use codec::for_each_record;
#[cfg(test)]
pub(crate) use codec::proposal;
#[cfg(test)]
pub(crate) use codec::records;
use group::{GroupPayload, release_group, take_group_round};
#[cfg(test)]
mod tests;

/// How long a shard waits for its group to commit what is proposed before it
/// takes one more round: a member without its group stops sooner than a few of
/// them add up.
const ROOM_WAIT: Duration = Duration::from_secs(10);

/// A shard's sink.
#[derive(Clone)]
pub(crate) enum Sink {
    /// The node's own log.
    Local {
        log: Arc<GroupLog>,
        completions: Arc<[Sender<Completion>]>,
        /// Per-shard highest log sequence whose completion finishes have run.
        completed_seqs: Arc<[ShardSeq]>,
        /// The most bytes one append, and so one record, takes.
        max_append_bytes: usize,
    },
    /// A replicated group's proposer, and whether a lost round stopped the
    /// node (fail-stop: its shards hold changes the group never took).
    Group {
        /// Set once the group's member started.
        proposer: Arc<OnceLock<Proposer>>,
        poisoned: Arc<AtomicBool>,
        completions: Arc<[Sender<GroupCompletion>]>,
        /// Per-shard highest proposed round sequence whose commit finishes ran.
        committed_seqs: Arc<[ShardSeq]>,
        /// The most bytes one entry takes.
        max_entry_bytes: usize,
        /// What the shards proposed and the group has not committed.
        backlog: Arc<Backlog>,
    },
}

/// A round handed to the sink and not yet released.
pub(crate) enum Pending {
    /// Appended up to this log sequence (`wrote` is true when this round
    /// logged new records).
    Appended { sequence: u64, wrote: bool },
    /// Encoded for the group; empty when it changed nothing.
    Proposed(Vec<u8>),
    /// Epoch-wrapped shared proposal prepared on the shard thread.
    Prepared(Option<Proposal>),
    /// A round too large for one entry, as several in order.
    Parts(Vec<Proposal>),
}

/// What an append answered, and why not when it did not: what follows for its
/// shard is the same whatever it was.
fn appended(answer: Result<u64, GroupLogError>) -> Option<u64> {
    answer
        .inspect_err(|error| tracing::error!("a round is not in the log: {error}"))
        .ok()
}

/// Appends the round's changes in chunks that fit one log block; returns the
/// sequence covering all of them, or `None` when an append failed.
fn append(log: &GroupLog, logged: Vec<Logged>, max_bytes: usize, previous: u64) -> Option<u64> {
    let mut sequence = previous;
    let mut chunk: Vec<Vec<u8>> = Vec::new();
    let mut chunk_bytes = 0_usize;
    for record in command::take_records(logged, max_bytes)? {
        let size = record.len().saturating_add(4);
        if !chunk.is_empty() && chunk_bytes.saturating_add(size) > max_bytes {
            sequence = appended(log.append_batch(std::mem::take(&mut chunk)))?;
            chunk_bytes = 0;
        }
        chunk_bytes = chunk_bytes.saturating_add(size);
        chunk.push(record);
    }
    if !chunk.is_empty() {
        sequence = appended(log.append_batch(chunk))?;
    }
    Some(sequence)
}

/// Appends an already length-framed raw round (`[u32_be len][record]...`) via
/// `GroupLog::append_framed_batch`, passing the single buffer directly when it
/// fits one block and splitting cleanly on record boundaries otherwise.
fn append_framed(log: &GroupLog, bytes: Vec<u8>, max_bytes: usize, previous: u64) -> Option<u64> {
    if bytes.is_empty() {
        return Some(previous);
    }
    if bytes.len() <= max_bytes {
        return appended(log.append_framed_batch(bytes));
    }
    let mut sequence = previous;
    let mut start = 0_usize;
    for end in command::part_ends(&bytes, max_bytes)? {
        let part = bytes.get(start..end)?;
        sequence = appended(log.append_framed_batch(part.to_vec()))?;
        start = end;
    }
    Some(sequence)
}

impl Sink {
    /// Returns the 9-byte `[NORMAL, epoch_be]` proposal header when running in
    /// replicated mode and the proposer is initialized, so `RoundLog` encodes
    /// straight into a zero-copy proposal buffer.
    pub(crate) fn proposal_prefix(&self) -> Option<[u8; 9]> {
        match self {
            Self::Group { proposer, .. } => proposer.get().map(Proposer::entry_prefix),
            Self::Local { .. } => None,
        }
    }

    /// Takes a shard round's accumulated changes; `None` when the sink failed
    /// for good.
    pub(crate) fn take_round(&self, round: RoundLog, previous: u64) -> Option<Pending> {
        match self {
            Self::Local {
                log,
                max_append_bytes,
                ..
            } => {
                let wrote = !round.is_empty();
                let appended = if round.other.is_empty() {
                    append_framed(log, round.raw_bytes, *max_append_bytes, previous)
                } else {
                    append(log, round.other, *max_append_bytes, previous)
                };
                appended.map(|sequence| Pending::Appended { sequence, wrote })
            }
            Self::Group {
                proposer,
                max_entry_bytes,
                ..
            } => take_group_round(proposer, round, *max_entry_bytes),
        }
    }

    /// Tells the bytes of changes that may not be on the disk yet, of which
    /// `queued` tells those the node's log has.
    pub(crate) fn waiting(
        &self,
        queued: impl Fn() -> u64 + Send + 'static,
    ) -> Box<dyn Fn() -> u64 + Send> {
        match self {
            Self::Local { .. } => Box::new(queued),
            Self::Group { backlog, .. } => {
                let backlog = Arc::clone(backlog);
                // What was proposed here goes from one to the other.
                Box::new(move || backlog.bytes().max(queued()))
            }
        }
    }

    /// Waits while the group has too much to commit; a node's own log makes
    /// its appends wait.
    pub(crate) fn wait_for_room(&self) {
        if let Self::Group { backlog, .. } = self {
            backlog.wait(ROOM_WAIT);
        }
    }

    /// Whether changes were lost, so that the shards hold what no restart
    /// brings back: the node's log failed, or the group lost a round.
    fn lost(&self) -> bool {
        match self {
            Self::Local { log, .. } => log.gauge().failed(),
            Self::Group {
                proposer, poisoned, ..
            } => poisoned.load(Ordering::Acquire) || proposer.get().is_none(),
        }
    }

    /// Finishes at once what promises nothing (ADR-065): refused when changes
    /// were lost.
    pub(crate) fn finish_now(&self, finishes: Vec<Finish>) {
        if finishes.is_empty() {
            return;
        }
        let outcome = if self.lost() {
            Err(ServiceError::Unavailable)
        } else {
            Ok(())
        };
        finish_all(finishes, &outcome);
    }

    /// Releases the round's replies once its changes are durable.
    pub(crate) fn release(
        &self,
        shard: u16,
        proposed_seq: u64,
        pending: Pending,
        finishes: Vec<Finish>,
    ) {
        match (self, pending) {
            (
                Self::Local {
                    completions,
                    completed_seqs,
                    ..
                },
                Pending::Appended { sequence, wrote },
            ) => {
                release_local(
                    completions,
                    completed_seqs,
                    shard,
                    (sequence, wrote),
                    finishes,
                );
            }
            (
                Self::Group {
                    proposer,
                    poisoned,
                    completions,
                    committed_seqs,
                    backlog,
                    ..
                },
                pending,
            ) => {
                let payload = match pending {
                    Pending::Prepared(proposal) => {
                        GroupPayload::Prepared(proposal.into_iter().collect())
                    }
                    Pending::Parts(proposals) => GroupPayload::Prepared(proposals),
                    Pending::Proposed(body) => GroupPayload::Raw(body),
                    Pending::Appended { .. } => {
                        return finish_all(finishes, &Err(ServiceError::Unavailable));
                    }
                };
                release_group(
                    (proposer, poisoned, completions, committed_seqs, backlog),
                    (shard, proposed_seq),
                    payload,
                    finishes,
                );
            }
            (_, _) => finish_all(finishes, &Err(ServiceError::Unavailable)),
        }
    }
}

fn finish_all(finishes: Vec<Finish>, outcome: &Result<(), ServiceError>) {
    for finish in finishes {
        finish.call(outcome.clone());
    }
}

fn completer_for<T>(completions: &[Sender<T>], shard: u16) -> Option<&Sender<T>> {
    let idx = usize::from(shard).checked_rem(completions.len())?;
    completions.get(idx)
}

fn release_local(
    completions: &[Sender<Completion>],
    completed_seqs: &[ShardSeq],
    shard: u16,
    (sequence, wrote): (u64, bool),
    finishes: Vec<Finish>,
) {
    if finishes.is_empty() {
        return;
    }
    if !wrote
        && completed_seqs
            .get(usize::from(shard))
            .is_some_and(|done| sequence <= done.load())
    {
        finish_all(finishes, &Ok(()));
        return;
    }
    let Some(sender) = completer_for(completions, shard) else {
        return finish_all(finishes, &Err(ServiceError::Unavailable));
    };
    if let Err(returned) = sender.send(Completion {
        shard,
        sequence,
        finishes,
    }) {
        finish_all(returned.0.finishes, &Err(ServiceError::Unavailable));
    }
}
