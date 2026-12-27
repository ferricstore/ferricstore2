//! A replicated group's side of a [`Sink`](super::Sink): a round as the
//! proposals it takes, and their release once the group committed them.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, OnceLock};

use wf_application::commands::queue::ServiceError;
use wf_consensus::group::{Proposal, Proposer};

use super::super::super::completer::{Finish, GroupCompletion, ShardSeq};
use super::super::command::{self, RoundLog};
use super::codec::proposal_with_prefix_owned;
use super::{Backlog, Pending, completer_for, finish_all};

/// A round larger than one entry of the group's log takes, as several
/// proposals of at most `max_bytes`, in order (ADR-055).
fn group_parts(prefix: [u8; 9], round: RoundLog, max_bytes: usize) -> Option<Vec<Proposal>> {
    let parts = if round.other.is_empty() {
        let framed = round.raw_bytes.get(round.raw_prefix..)?;
        let mut start = 0_usize;
        command::part_ends(framed, max_bytes.saturating_sub(prefix.len()))?
            .into_iter()
            .map(|end| {
                let part = framed.get(start..end)?;
                start = end;
                Some([&prefix[..], part].concat())
            })
            .collect::<Option<Vec<_>>>()?
    } else {
        let records = command::take_records(round.other, max_bytes)?;
        command::framed_parts(&prefix, &records, max_bytes)?
    };
    parts.into_iter().map(Proposal::from_prefixed_vec).collect()
}

pub(super) fn take_group_round(
    proposer: &OnceLock<Proposer>,
    round: RoundLog,
    max_bytes: usize,
) -> Option<Pending> {
    if round.is_empty() {
        return Some(Pending::Prepared(None));
    }
    if round.bytes() > max_bytes
        && let Some(proposer) = proposer.get()
    {
        return group_parts(proposer.entry_prefix(), round, max_bytes).map(Pending::Parts);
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

pub(super) type GroupState<'a> = (
    &'a OnceLock<Proposer>,
    &'a AtomicBool,
    &'a [Sender<GroupCompletion>],
    &'a [ShardSeq],
    &'a Arc<Backlog>,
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

pub(super) enum GroupPayload {
    /// The round's entries in order; none when it changed nothing.
    Prepared(Vec<Proposal>),
    Raw(Vec<u8>),
}

impl GroupPayload {
    fn is_empty(&self) -> bool {
        match self {
            Self::Prepared(proposals) => proposals.is_empty(),
            Self::Raw(body) => body.is_empty(),
        }
    }

    /// The bytes of its last entry.
    fn last_bytes(&self) -> usize {
        match self {
            Self::Prepared(proposals) => proposals.last().map_or(0, |last| last.bytes().len()),
            Self::Raw(body) => body.len(),
        }
    }
}

pub(super) fn release_group(
    (proposer, poisoned, completions, committed_seqs, backlog): GroupState<'_>,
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
    let on_its_way = backlog.add(payload.last_bytes());
    let done = Box::new(move |outcome| {
        drop(on_its_way);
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
        GroupPayload::Prepared(mut proposals) => {
            let last = proposals.pop();
            for part in proposals {
                // One that is lost loses the ones after it on its lane.
                let on_its_way = backlog.add(part.bytes().len());
                let done = Box::new(move |_| drop(on_its_way));
                proposer.propose_prepared(shard, Some(part), done);
            }
            proposer.propose_prepared(shard, last, done);
        }
        GroupPayload::Raw(body) => {
            proposer.propose(shard, (!body.is_empty()).then_some(body), done);
        }
    }
}
