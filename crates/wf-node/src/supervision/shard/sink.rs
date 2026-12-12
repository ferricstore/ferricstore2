//! Where a shard round's changes go (ADR-018): the node's own group log,
//! whose completer releases the round's replies after the sync, or a
//! replicated group's proposer, which releases them after the commit. A
//! round without changes waits for the shard's earlier rounds either way.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, OnceLock};

use wf_application::commands::queue::ServiceError;
use wf_consensus::group::{Proposal, Proposer};
use wf_storage::log::GroupLog;

use super::super::completer::{Completion, Finish};
use super::command::{self, Logged, RoundLog};

/// A shard's sink.
#[derive(Clone)]
pub(crate) enum Sink {
    /// The node's own log.
    Local {
        log: Arc<GroupLog>,
        completions: Sender<Completion>,
        /// Per-shard highest log sequence whose completion finishes have run.
        completed_seqs: Arc<[AtomicU64]>,
        /// The most bytes one append, and so one record, takes.
        max_append_bytes: usize,
    },
    /// A replicated group's proposer, and whether a lost round stopped the
    /// node (fail-stop: its shards hold changes the group never took).
    Group {
        /// Set once the group's member started.
        proposer: Arc<OnceLock<Proposer>>,
        poisoned: Arc<AtomicBool>,
        /// Why the first lost round was lost.
        lost: Arc<OnceLock<String>>,
        /// Per-shard highest proposed round sequence whose commit finishes ran.
        committed_seqs: Arc<[AtomicU64]>,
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

/// A round's records as one proposal: each a `u32` length and its bytes;
/// empty for a round without changes. A run of after-images sharing a
/// payload is one record however long: the proposal holds the round
/// whole either way.
pub(crate) fn proposal(logged: &[Logged]) -> Option<Vec<u8>> {
    if !logged
        .iter()
        .any(|change| matches!(change, Logged::Put { .. }))
    {
        return proposal_direct(logged);
    }
    let records = command::records(logged, usize::MAX)?;
    let size = records.iter().try_fold(0_usize, |total, record| {
        total.checked_add(record.len().checked_add(4)?)
    })?;
    // In a buffer of its exact size, as each record is (ADR-032).
    let mut body = Vec::with_capacity(size);
    for record in records {
        body.extend_from_slice(&u32::try_from(record.len()).ok()?.to_be_bytes());
        body.extend_from_slice(&record);
    }
    Some(body)
}

/// Writes non-`Put` changes directly into one exact-size proposal buffer
/// without allocating intermediate per-record `Vec<u8>`s.
fn proposal_direct(logged: &[Logged]) -> Option<Vec<u8>> {
    let size = logged.iter().try_fold(0_usize, |total, change| {
        total.checked_add(change.encoded_len()?.checked_add(4)?)
    })?;
    let mut body = Vec::with_capacity(size);
    for change in logged {
        let len = change.encoded_len()?;
        body.extend_from_slice(&u32::try_from(len).ok()?.to_be_bytes());
        change.write(&mut body)?;
    }
    Some(body)
}

/// Visits every length-prefixed record in a proposal without allocating.
pub(crate) fn for_each_record(mut body: &[u8], mut visit: impl FnMut(&[u8]) -> bool) -> bool {
    while let Some((length, rest)) = body.split_first_chunk::<4>() {
        let Some((record, next)) = usize::try_from(u32::from_be_bytes(*length))
            .ok()
            .and_then(|len| rest.split_at_checked(len))
        else {
            return false;
        };
        if !visit(record) {
            return false;
        }
        body = next;
    }
    body.is_empty()
}

/// A proposal's records.
#[cfg(test)]
pub(crate) fn records(body: &[u8]) -> Option<Vec<Vec<u8>>> {
    let mut out = Vec::new();
    for_each_record(body, |record| {
        out.push(record.to_vec());
        true
    })
    .then_some(out)
}

fn take_group_round(proposer: &OnceLock<Proposer>, round: RoundLog) -> Option<Pending> {
    let body = if round.other.is_empty() {
        round.raw_bytes
    } else {
        proposal(&round.other)?
    };
    if body.is_empty() {
        return Some(Pending::Prepared(None));
    }
    if let Some(proposer) = proposer.get() {
        Some(Pending::Prepared(Some(proposer.prepare(&[&body]))))
    } else {
        Some(Pending::Proposed(body))
    }
}

impl Sink {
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
                    lost,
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
                    (proposer, poisoned, lost, committed_seqs),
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

fn release_local(
    completions: &Sender<Completion>,
    completed_seqs: &[AtomicU64],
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
            .is_some_and(|done| sequence <= done.load(Ordering::Acquire))
    {
        finish_all(finishes, &Ok(()));
        return;
    }
    if let Err(returned) = completions.send(Completion {
        shard,
        sequence,
        finishes,
    }) {
        finish_all(returned.0.finishes, &Err(ServiceError::Unavailable));
    }
}

/// Replies after the commit; a round the group did not take stops the
/// node (fail-stop, ADR-018), which keeps why.
fn committed(
    (poisoned, lost, committed_seqs): (&AtomicBool, &OnceLock<String>, &[AtomicU64]),
    (shard, proposed_seq, advance): (u16, u64, bool),
    finishes: Vec<Finish>,
    committed: Result<(), String>,
) {
    let outcome = match committed {
        Ok(()) => Ok(()),
        Err(reason) => {
            // Only the first lost round's reason is kept, and logged.
            if lost.set(reason).is_ok() {
                let reason = lost.get().map_or("", String::as_str);
                tracing::error!("a replicated round was lost ({reason}); the node stops");
            }
            poisoned.store(true, Ordering::Release);
            Err(ServiceError::Unavailable)
        }
    };
    finish_all(finishes, &outcome);
    if advance
        && outcome.is_ok()
        && let Some(slot) = committed_seqs.get(usize::from(shard))
    {
        slot.store(proposed_seq, Ordering::Release);
    }
}

type GroupState<'a> = (
    &'a OnceLock<Proposer>,
    &'a Arc<AtomicBool>,
    &'a Arc<OnceLock<String>>,
    &'a Arc<[AtomicU64]>,
);

fn group_read_caught_up(
    poisoned: &AtomicBool,
    committed_seqs: &[AtomicU64],
    shard: u16,
    proposed_seq: u64,
) -> bool {
    !poisoned.load(Ordering::Acquire)
        && committed_seqs
            .get(usize::from(shard))
            .is_some_and(|done| done.load(Ordering::Acquire) == proposed_seq)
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
    (proposer, poisoned, lost, committed_seqs): GroupState<'_>,
    (shard, proposed_seq): (u16, u64),
    payload: GroupPayload,
    finishes: Vec<Finish>,
) {
    let empty = payload.is_empty();
    if finishes.is_empty() && empty {
        return;
    }
    let Some(proposer) = proposer.get() else {
        return finish_all(finishes, &Err(ServiceError::Unavailable));
    };
    if empty && group_read_caught_up(poisoned, committed_seqs, shard, proposed_seq) {
        finish_all(finishes, &Ok(()));
        return;
    }
    let advance = !empty;
    let (poisoned, lost, committed_seqs) = (
        Arc::clone(poisoned),
        Arc::clone(lost),
        Arc::clone(committed_seqs),
    );
    let done = Box::new(move |done| {
        committed(
            (&poisoned, &lost, &committed_seqs),
            (shard, proposed_seq, advance),
            finishes,
            done,
        );
    });
    match payload {
        GroupPayload::Prepared(proposal) => proposer.propose_prepared(shard, proposal, done),
        GroupPayload::Raw(body) => {
            proposer.propose(shard, (!body.is_empty()).then_some(body), done);
        }
    }
}
