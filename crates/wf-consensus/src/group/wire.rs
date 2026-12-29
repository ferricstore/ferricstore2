//! Raft messages between members (ADR-018), as bytes.
//!
//! A request starts with its recipient: the group's id (the first eight
//! bytes of the SHA-256 of its member list, [`group_id`]) and the member's
//! id. A member refuses a request for another group or member, so traffic
//! that reaches it by a reused address or a mistyped member list moves
//! nothing. Then comes its kind (`1` append entries, `2` vote, `3`
//! pre-vote, `4` a full snapshot: the leader's vote, the snapshot's metadata
//! and its length, its bytes following in frames of their own); a response
//! with its outcome (`0` an append accepted up to
//! an optional log id, `1` an append conflict at a log id, `2` a higher vote,
//! `3` a vote response, `4` a failure with its text, `5` a snapshot taken,
//! with the receiver's vote). Kind `6` asks what a member holds (ADR-019);
//! its answer is `6`, its last log index as a presence byte and the index,
//! the vote it holds as its term and member (ADR-042), and whether it joins
//! as a voter (ADR-020). Kind `7`
//! asks for the member's newest snapshot if its last index is past one
//! index and at most another (a leader trimming its log, ADR-018 phase 3);
//! its answer is `7`, a presence byte, then the snapshot's metadata and
//! length, its bytes following as for kind `4`. Kind `8` asks the leader
//! for its read index; its answer is `8` and the index. Kind `9` asks the
//! leader to give a member a role (ADR-020): the member's id and `1` for
//! voter or `0` for replica; its answer is `9`. Kind `10` asks a member to
//! take over leadership (ADR-034, `transfer`). Kind `11` asks for the newest
//! format level a member reads (ADR-047); its answer is `11` and the level as
//! a `u16`. Kind `12` asks what a member has left of its memory and disk
//! (ADR-060), with how soon the leader's own disk needs a snapshot (`0` not,
//! `1` soon, `2` now); its answer is `12`, how far each has run down, whether
//! it takes one more small and one more large change, and the bytes its log
//! may still take behind a presence byte. A vote is its term, node
//! and committed byte; an optional log id is a presence byte and the id's
//! term, node and index; an entry is its id, its payload length and payload
//! (`codec::encode`). Conflict hints are not sent; they are optional.

mod append;
mod reader;
mod recipient;
mod response;
#[cfg(test)]
mod tests;
mod transfer;

use std::io;
use std::sync::Arc;

use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, VoteOf};

use wf_ports::consensus::log::EntryBytes;
use wf_ports::consensus::reserves::Left;

use super::roles::Role;
use super::supplies::Need;
use super::{Config, codec, snapshot};
#[cfg(test)]
pub(crate) use append::encode_append;
pub(crate) use append::{AppendWire, encode_append_wire};
use reader::Reader;
pub(crate) use recipient::{Recipient, group_id};
#[cfg(test)]
pub(crate) use response::encode_response;
pub(crate) use response::{decode_response, encode_response_into};

/// A request from one member to another.
pub(crate) enum Request {
    /// Entries, or a heartbeat.
    Append(AppendEntriesRequest<Config>),
    /// A candidate's vote request.
    Vote(VoteRequest<Config>),
    /// A pre-vote probe.
    PreVote(VoteRequest<Config>),
    /// A snapshot for a member the log no longer reaches: the leader's vote,
    /// the snapshot's metadata and its length in bytes, which follow.
    Snapshot(VoteOf<Config>, SnapshotMetaOf<Config>, u64),
    /// What the member holds, asked by a member that starts without a log
    /// (ADR-019).
    Status,
    /// The member's newest snapshot, if its last index is past `after` and
    /// at most `upto`.
    Newest {
        /// The index the snapshot must be past.
        after: u64,
        /// The highest last index the snapshot may have.
        upto: u64,
        /// The ids of the member's snapshot parts the asker holds copies
        /// of (ADR-023).
        held: Vec<u64>,
    },
    /// The index a follower must apply through before it answers a read
    /// (ADR-018), from a leader that confirmed it still leads.
    ReadIndex,
    /// Gives member `.0` role `.1`, asked of the leader (ADR-020).
    Change(u64, Role),
    /// Asks a member to take over leadership (ADR-034).
    TransferLeader(TransferLeaderRequest<Config>),
    /// The newest format level the member reads (ADR-047).
    Level,
    /// What the member has left of its memory and disk, asked by the leader,
    /// whose own disk needs a snapshot so soon (ADR-060).
    Left(Need),
}

/// What a member holds: its last log index, the vote it holds, and the
/// role it joins with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Held {
    /// Its last log index, if it holds any log.
    pub(crate) last_log: Option<u64>,
    /// The vote it holds: the newest leader it knows, or the candidate it
    /// voted for (ADR-042).
    pub(crate) vote: Leader,
    /// Whether it joins as a voter; a replica joins as a learner (ADR-020).
    pub(crate) voter: bool,
}

/// A leader id as the group's `OpenRaft` leader ids (`leader_id_adv`) hold
/// it: a term and the member that leads it, or that a vote in it went to.
/// Ordered by term and then by member, as `OpenRaft` orders them, so a term
/// may have more than one leader, one after another.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Leader {
    /// The term.
    pub(crate) term: u64,
    /// The member.
    pub(crate) member: u64,
}

impl Leader {
    /// The leader id `vote` went to.
    pub(crate) const fn of(vote: &VoteOf<Config>) -> Self {
        Self {
            term: vote.leader_id.term,
            member: vote.leader_id.node_id,
        }
    }
}

/// The answer to a [`Request`].
pub(crate) enum Response {
    /// To an append.
    Append(AppendResult<Config>),
    /// To a vote or pre-vote.
    Vote(VoteResponse<Config>),
    /// The member could not handle the request.
    Failed(String),
    /// To a snapshot.
    Snapshot(SnapshotResponse<Config>),
    /// To a status request.
    Status(Held),
    /// To a request for the newest snapshot: its metadata and length in
    /// bytes, which follow, or none in the range asked.
    Newest(Option<(SnapshotMetaOf<Config>, u64)>),
    /// To a read index request.
    ReadIndex(u64),
    /// To a role change: committed.
    Changed,
    /// To a hand-over of leadership.
    Transferred(TransferLeaderResponse<Config>),
    /// To a request for the newest format level the member reads.
    Level(u16),
    /// To a request for what the member has left.
    Left(Left),
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "malformed peer message")
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn put_vote(out: &mut Vec<u8>, vote: &VoteOf<Config>) {
    out.extend_from_slice(&codec::vote_bytes(vote));
}

fn put_log_id(out: &mut Vec<u8>, log_id: Option<&LogIdOf<Config>>) {
    match log_id.map(codec::entry_id) {
        Some(id) => {
            out.push(1);
            put_u64(out, id.term);
            put_u64(out, id.node);
            put_u64(out, id.index);
        }
        None => out.push(0),
    }
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> io::Result<()> {
    out.extend_from_slice(
        &u32::try_from(bytes.len())
            .map_err(|_| invalid())?
            .to_be_bytes(),
    );
    out.extend_from_slice(bytes);
    Ok(())
}

fn put_snapshot(out: &mut Vec<u8>, meta: &SnapshotMetaOf<Config>, length: u64) -> io::Result<()> {
    put_bytes(out, &snapshot::meta_bytes(meta)?)?;
    put_u64(out, length);
    Ok(())
}

/// A request for `recipient` as bytes.
///
/// # Errors
/// An entry or batch too large for the format.
pub(crate) fn encode_request(recipient: Recipient, request: &Request) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    put_u64(&mut out, recipient.group);
    put_u64(&mut out, recipient.member);
    match request {
        Request::Append(append) => {
            out.push(1);
            put_vote(&mut out, &append.vote);
            put_log_id(&mut out, append.prev_log_id.as_ref());
            put_log_id(&mut out, append.leader_commit.as_ref());
            let count = u32::try_from(append.entries.len()).map_err(|_| invalid())?;
            out.extend_from_slice(&count.to_be_bytes());
            for entry in &append.entries {
                put_log_id(&mut out, Some(&entry.log_id));
                put_bytes(&mut out, &codec::encode(entry)?)?;
            }
        }
        Request::Snapshot(vote, meta, length) => {
            out.push(4);
            put_vote(&mut out, vote);
            put_snapshot(&mut out, meta, *length)?;
        }
        Request::Status => out.push(6),
        Request::ReadIndex => out.push(8),
        Request::Level => out.push(11),
        Request::Left(need) => out.extend_from_slice(&[
            12,
            match need {
                Need::None => 0,
                Need::Soon => 1,
                Need::Now => 2,
            },
        ]),
        Request::Change(member, role) => {
            out.push(9);
            put_u64(&mut out, *member);
            out.push(u8::from(*role == Role::Voter));
        }
        Request::Newest { after, upto, held } => {
            out.push(7);
            put_u64(&mut out, *after);
            put_u64(&mut out, *upto);
            put_u64(&mut out, u64::try_from(held.len()).map_err(|_| invalid())?);
            for part in held {
                put_u64(&mut out, *part);
            }
        }
        Request::TransferLeader(transfer) => {
            out.push(10);
            transfer::put_request(&mut out, transfer);
        }
        Request::Vote(vote) | Request::PreVote(vote) => {
            out.push(if matches!(request, Request::Vote(_)) {
                2
            } else {
                3
            });
            put_vote(&mut out, &vote.vote);
            put_log_id(&mut out, vote.last_log_id.as_ref());
        }
    }
    Ok(out)
}

/// A request and its recipient from their bytes.
///
/// # Errors
/// Bytes no member wrote.
pub(crate) fn decode_request(bytes: &[u8]) -> io::Result<(Recipient, Request)> {
    let mut reader = Reader(bytes);
    let recipient = Recipient {
        group: reader.u64()?,
        member: reader.u64()?,
    };
    let request = match reader.u8()? {
        1 => {
            let vote = reader.vote()?;
            let prev_log_id = reader.log_id()?;
            let leader_commit = reader.log_id()?;
            let count = usize::try_from(reader.u32()?).map_err(|_| invalid())?;
            let max_entries = reader.0.len().checked_div(29).unwrap_or(0);
            let mut entries = Vec::with_capacity(count.min(max_entries));
            for _ in 0..count {
                let id = reader.entry_id()?.ok_or_else(invalid)?;
                let entry = EntryBytes::from_slice(reader.bytes()?);
                entries.push(codec::decode(id, entry)?);
            }
            Request::Append(AppendEntriesRequest {
                vote,
                prev_log_id,
                entries,
                leader_commit,
            })
        }
        4 => {
            let vote = reader.vote()?;
            let (meta, length) = reader.snapshot()?;
            Request::Snapshot(vote, meta, length)
        }
        6 => Request::Status,
        8 => Request::ReadIndex,
        11 => Request::Level,
        12 => Request::Left(match reader.u8()? {
            0 => Need::None,
            1 => Need::Soon,
            2 => Need::Now,
            _ => return Err(invalid()),
        }),
        9 => {
            let member = reader.u64()?;
            match reader.u8()? {
                0 => Request::Change(member, Role::Replica),
                1 => Request::Change(member, Role::Voter),
                _ => return Err(invalid()),
            }
        }
        7 => {
            let (after, upto) = (reader.u64()?, reader.u64()?);
            let mut held = Vec::new();
            for _ in 0..reader.u64()? {
                held.push(reader.u64()?);
            }
            Request::Newest { after, upto, held }
        }
        10 => Request::TransferLeader(transfer::read_request(&mut reader)?),
        kind @ (2 | 3) => {
            let vote = VoteRequest::new(reader.vote()?, reader.log_id()?);
            if kind == 2 {
                Request::Vote(vote)
            } else {
                Request::PreVote(vote)
            }
        }
        _ => return Err(invalid()),
    };
    reader.done((recipient, request))
}

/// Whether `body` is a non-empty `AppendEntries` frame (> max 88-byte heartbeat).
pub(crate) fn is_nonempty_append(body: &[u8]) -> bool {
    body.len() > 88 && body.get(16) == Some(&1)
}

/// Decodes a request backed by a single owned `Arc<Vec<u8>>` frame, slicing
/// every `AppendEntries` payload directly out of `frame` with zero copies.
///
/// # Errors
/// Bytes no member wrote.
pub(crate) fn decode_request_owned(frame: &Arc<Vec<u8>>) -> io::Result<(Recipient, Request)> {
    let total_len = frame.len();
    let mut reader = Reader(frame);
    let recipient = Recipient {
        group: reader.u64()?,
        member: reader.u64()?,
    };
    if reader.u8()? != 1 {
        return decode_request(frame);
    }
    let vote = reader.vote()?;
    let prev_log_id = reader.log_id()?;
    let leader_commit = reader.log_id()?;
    let count = usize::try_from(reader.u32()?).map_err(|_| invalid())?;
    let max_entries = reader.0.len().checked_div(29).unwrap_or(0);
    let mut entries = Vec::with_capacity(count.min(max_entries));
    for _ in 0..count {
        let id = reader.entry_id()?.ok_or_else(invalid)?;
        let (start, len) = reader.bytes_span(total_len)?;
        let entry = EntryBytes::sliced(Arc::clone(frame), start, len);
        entries.push(codec::decode(id, entry)?);
    }
    let request = Request::Append(AppendEntriesRequest {
        vote,
        prev_log_id,
        entries,
        leader_commit,
    });
    reader.done((recipient, request))
}
