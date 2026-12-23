//! Where a shard round's changes go (ADR-018): the node's own group log,
//! whose completer releases the round's replies after the sync, or a
//! replicated group's proposer, which releases them after the commit. A
//! round without changes waits for the shard's earlier rounds either way.

mod codec;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, OnceLock};

use wf_application::commands::queue::ServiceError;
use wf_consensus::group::{Proposal, Proposer};
use wf_storage::log::GroupLog;

use super::super::completer::{Completion, Finish, GroupCompletion, ShardSeq};
use super::command::{self, Logged, RoundLog};
pub(crate) use codec::for_each_record;
#[cfg(test)]
pub(crate) use codec::proposal;
use codec::proposal_with_prefix_owned;
#[cfg(test)]
pub(crate) use codec::records;
#[cfg(test)]
mod tests;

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
            sequence = log.append_batch(std::mem::take(&mut chunk)).ok()?;
            chunk_bytes = 0;
        }
        chunk_bytes = chunk_bytes.saturating_add(size);
        chunk.push(record);
    }
    if !chunk.is_empty() {
        sequence = log.append_batch(chunk).ok()?;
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
        return log.append_framed_batch(bytes).ok();
    }
    let mut sequence = previous;
    let mut rest = bytes.as_slice();
    let mut chunk_start = 0_usize;
    let mut pos = 0_usize;
    while let Some((prefix, tail)) = rest.split_first_chunk::<4>() {
        let len = usize::try_from(u32::from_be_bytes(*prefix)).ok()?;
        let (_, after) = tail.split_at_checked(len)?;
        let entry_size = len.checked_add(4)?;
        if pos > chunk_start
            && pos.saturating_sub(chunk_start).saturating_add(entry_size) > max_bytes
        {
            let slice = bytes.get(chunk_start..pos)?;
            sequence = log.append_framed_batch(slice.to_vec()).ok()?;
            chunk_start = pos;
        }
        pos = pos.checked_add(entry_size)?;
        rest = after;
    }
    if !rest.is_empty() {
        return None;
    }
    if pos > chunk_start {
        let slice = bytes.get(chunk_start..pos)?;
        sequence = log.append_framed_batch(slice.to_vec()).ok()?;
    }
    Some(sequence)
}

fn take_group_round(proposer: &OnceLock<Proposer>, round: RoundLog) -> Option<Pending> {
    if round.is_empty() {
        return Some(Pending::Prepared(None));
    }
    if round.other.is_empty() {
        if round.raw_prefix == 9 {
            return Proposal::from_prefixed_vec(round.raw_bytes)
                .map(|proposal| Pending::Prepared(Some(proposal)));
        }
        if let Some(proposer) = proposer.get() {
            return Some(Pending::Prepared(Some(
                proposer.prepare(&[&round.raw_bytes]),
            )));
        }
        return Some(Pending::Proposed(round.raw_bytes));
    }
    if let Some(proposer) = proposer.get() {
        let body = proposal_with_prefix_owned(&proposer.entry_prefix(), round.other)?;
        return Some(Pending::Prepared(Some(Proposal::from_prefixed_vec(body)?)));
    }
    let body = proposal_with_prefix_owned(&[], round.other)?;
    Some(Pending::Proposed(body))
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
            Self::Group { proposer, .. } => take_group_round(proposer, round),
        }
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
                },
                pending @ (Pending::Prepared(_) | Pending::Proposed(_)),
            ) => {
                let payload = match pending {
                    Pending::Prepared(proposal) => GroupPayload::Prepared(proposal),
                    Pending::Proposed(body) => GroupPayload::Raw(body),
                    Pending::Appended { .. } => return,
                };
                release_group(
                    (proposer, poisoned, completions, committed_seqs),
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

type GroupState<'a> = (
    &'a OnceLock<Proposer>,
    &'a AtomicBool,
    &'a [Sender<GroupCompletion>],
    &'a [ShardSeq],
);

fn group_read_caught_up(
    poisoned: &AtomicBool,
    committed_seqs: &[ShardSeq],
    shard: u16,
    proposed_seq: u64,
) -> bool {
    !poisoned.load(Ordering::Acquire)
        && committed_seqs
            .get(usize::from(shard))
            .is_some_and(|done| done.load() == proposed_seq)
}

enum GroupPayload {
    Prepared(Option<Proposal>),
    Raw(Vec<u8>),
}

impl GroupPayload {
    fn is_empty(&self) -> bool {
        match self {
            Self::Prepared(proposal) => proposal.is_none(),
            Self::Raw(body) => body.is_empty(),
        }
    }
}

fn release_group(
    (proposer, poisoned, completions, committed_seqs): GroupState<'_>,
    (shard, proposed_seq): (u16, u64),
    payload: GroupPayload,
    finishes: Vec<Finish>,
) {
    let empty = payload.is_empty();
    if finishes.is_empty() && empty {
        return;
    }
    let Some(proposer) = proposer.get() else {
        if !empty {
            poisoned.store(true, Ordering::Release);
        }
        return finish_all(finishes, &Err(ServiceError::Unavailable));
    };
    if empty && group_read_caught_up(poisoned, committed_seqs, shard, proposed_seq) {
        finish_all(finishes, &Ok(()));
        return;
    }
    let Some(sender) = completer_for(completions, shard).cloned() else {
        if !empty {
            poisoned.store(true, Ordering::Release);
        }
        return finish_all(finishes, &Err(ServiceError::Unavailable));
    };
    let advance = !empty;
    let done = Box::new(move |outcome| {
        let completion = GroupCompletion {
            shard,
            proposed_seq,
            advance,
            finishes,
            outcome,
        };
        if let Err(returned) = sender.send(completion) {
            finish_all(returned.0.finishes, &Err(ServiceError::Unavailable));
        }
    });
    match payload {
        GroupPayload::Prepared(proposal) => proposer.propose_prepared(shard, proposal, done),
        GroupPayload::Raw(body) => {
            proposer.propose(shard, (!body.is_empty()).then_some(body), done);
        }
    }
}
