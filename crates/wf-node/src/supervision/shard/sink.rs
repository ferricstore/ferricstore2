//! Where a shard round's changes go (ADR-018): the node's own group log,
//! whose completer releases the round's replies after the sync, or a
//! replicated group's proposer, which releases them after the commit. A
//! round without changes waits for the shard's earlier rounds either way.

use std::sync::atomic::{AtomicBool, Ordering};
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
    },
}

/// A round handed to the sink and not yet released.
pub(crate) enum Pending {
    /// Appended up to this log sequence.
    Appended(u64),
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

/// Appends a flat packed raw round via `GroupLog::append_packed_batch`,
/// passing the single buffer directly when it fits one block and splitting
/// cleanly across chunks otherwise.
fn append_packed(
    log: &GroupLog,
    bytes: Vec<u8>,
    lengths: Vec<u32>,
    max_bytes: usize,
    previous: u64,
) -> Option<u64> {
    if lengths.is_empty() {
        return Some(previous);
    }
    let framed = bytes.len().saturating_add(lengths.len().saturating_mul(4));
    if framed <= max_bytes {
        return log.append_packed_batch(bytes, lengths).ok();
    }
    let mut sequence = previous;
    let mut cursor = bytes.as_slice();
    let mut chunk_bytes = Vec::new();
    let mut chunk_lens = Vec::new();
    let mut chunk_framed = 0_usize;
    for len in lengths {
        let len_usize = usize::try_from(len).ok()?;
        let (record, rest) = cursor.split_at_checked(len_usize)?;
        cursor = rest;
        let size = len_usize.saturating_add(4);
        if !chunk_lens.is_empty() && chunk_framed.saturating_add(size) > max_bytes {
            sequence = log
                .append_packed_batch(
                    std::mem::take(&mut chunk_bytes),
                    std::mem::take(&mut chunk_lens),
                )
                .ok()?;
            chunk_framed = 0;
        }
        chunk_bytes.extend_from_slice(record);
        chunk_lens.push(len);
        chunk_framed = chunk_framed.saturating_add(size);
    }
    if !chunk_lens.is_empty() {
        sequence = log.append_packed_batch(chunk_bytes, chunk_lens).ok()?;
    }
    Some(sequence)
}

/// Encodes a packed raw round into one proposal body (`[u32 len][record]...`).
fn proposal_packed(bytes: &[u8], lengths: &[u32]) -> Option<Vec<u8>> {
    let size = bytes.len().checked_add(lengths.len().checked_mul(4)?)?;
    let mut body = Vec::with_capacity(size);
    let mut cursor = bytes;
    for &len in lengths {
        let len_usize = usize::try_from(len).ok()?;
        let (record, rest) = cursor.split_at_checked(len_usize)?;
        cursor = rest;
        body.extend_from_slice(&len.to_be_bytes());
        body.extend_from_slice(record);
    }
    Some(body)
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

/// A proposal's records as borrowed slices (zero allocations per record).
pub(crate) fn record_slices(mut body: &[u8]) -> Option<Vec<&[u8]>> {
    let mut records = Vec::new();
    while let Some((length, rest)) = body.split_first_chunk::<4>() {
        let length = usize::try_from(u32::from_be_bytes(*length)).ok()?;
        let record = rest.get(..length)?;
        records.push(record);
        body = rest.get(length..)?;
    }
    body.is_empty().then_some(records)
}

/// A proposal's records.
#[cfg(test)]
pub(crate) fn records(body: &[u8]) -> Option<Vec<Vec<u8>>> {
    record_slices(body).map(|slices| slices.into_iter().map(<[u8]>::to_vec).collect())
}

/// Encodes a round's changes into one proposal body (`[u32 len][record]...`).
fn round_proposal(round: &RoundLog) -> Option<Vec<u8>> {
    if !round.other.is_empty() {
        return proposal(&round.other);
    }
    if round.raw_lens.is_empty() {
        return Some(Vec::new());
    }
    proposal_packed(&round.raw_bytes, &round.raw_lens)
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
                if round.other.is_empty() {
                    append_packed(
                        log,
                        round.raw_bytes,
                        round.raw_lens,
                        *max_append_bytes,
                        previous,
                    )
                    .map(Pending::Appended)
                } else {
                    append(log, round.other, *max_append_bytes, previous).map(Pending::Appended)
                }
            }
            Self::Group { proposer, .. } => {
                let body = round_proposal(&round)?;
                if body.is_empty() {
                    return Some(Pending::Prepared(None));
                }
                if let Some(proposer) = proposer.get() {
                    Some(Pending::Prepared(Some(proposer.prepare(&[&body]))))
                } else {
                    Some(Pending::Proposed(body))
                }
            }
        }
    }

    /// Releases the round's replies once its changes are durable.
    pub(crate) fn release(&self, shard: u16, pending: Pending, finishes: Vec<Finish>) {
        match (self, pending) {
            (
                Self::Local {
                    log, completions, ..
                },
                Pending::Appended(sequence),
            ) => {
                release_local(log, completions, sequence, finishes);
            }
            (
                Self::Group {
                    proposer,
                    poisoned,
                    lost,
                },
                Pending::Prepared(proposal),
            ) => {
                release_group_prepared((proposer, poisoned, lost), shard, proposal, finishes);
            }
            (
                Self::Group {
                    proposer,
                    poisoned,
                    lost,
                },
                Pending::Proposed(body),
            ) => {
                release_group((proposer, poisoned, lost), shard, body, finishes);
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
    log: &GroupLog,
    completions: &Sender<Completion>,
    sequence: u64,
    finishes: Vec<Finish>,
) {
    if finishes.is_empty() {
        return;
    }
    if sequence == 0 && log.durable_through() == 0 {
        finish_all(finishes, &Ok(()));
        return;
    }
    if let Err(returned) = completions.send(Completion { sequence, finishes }) {
        finish_all(returned.0.finishes, &Err(ServiceError::Unavailable));
    }
}

/// Replies after the commit; a round the group did not take stops the
/// node (fail-stop, ADR-018), which keeps why.
fn committed(
    (poisoned, lost): (&AtomicBool, &OnceLock<String>),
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
}

fn release_group_prepared(
    (proposer, poisoned, lost): (
        &OnceLock<Proposer>,
        &Arc<AtomicBool>,
        &Arc<OnceLock<String>>,
    ),
    shard: u16,
    proposal: Option<Proposal>,
    finishes: Vec<Finish>,
) {
    if finishes.is_empty() && proposal.is_none() {
        return;
    }
    let Some(proposer) = proposer.get() else {
        return finish_all(finishes, &Err(ServiceError::Unavailable));
    };
    let (poisoned, lost) = (Arc::clone(poisoned), Arc::clone(lost));
    proposer.propose_prepared(
        shard,
        proposal,
        Box::new(move |done| committed((&poisoned, &lost), finishes, done)),
    );
}

fn release_group(
    (proposer, poisoned, lost): (
        &OnceLock<Proposer>,
        &Arc<AtomicBool>,
        &Arc<OnceLock<String>>,
    ),
    shard: u16,
    body: Vec<u8>,
    finishes: Vec<Finish>,
) {
    if finishes.is_empty() && body.is_empty() {
        return;
    }
    let Some(proposer) = proposer.get() else {
        return finish_all(finishes, &Err(ServiceError::Unavailable));
    };
    let (poisoned, lost) = (Arc::clone(poisoned), Arc::clone(lost));
    proposer.propose(
        shard,
        (!body.is_empty()).then_some(body),
        Box::new(move |done| committed((&poisoned, &lost), finishes, done)),
    );
}
