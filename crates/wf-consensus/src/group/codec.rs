//! `OpenRaft` entries and votes as the entry log's bytes.
//!
//! An entry's bytes start with its payload kind: `0` blank, `1` a proposal
//! (its bytes follow), `2` a membership (the joint configurations, each a
//! count and its voters, then every member). A vote is its term, node and a
//! committed byte. Integers are big-endian. A proposal holds its entry's
//! bytes, so encoding and decoding one shares them.

use std::collections::BTreeSet;
use std::io;
use std::sync::Arc;

use openraft::impls::leader_id_adv::LeaderId;
use openraft::type_config::alias::{EntryOf, LogIdOf, MembershipOf, VoteOf};
use openraft::{EntryPayload, LogId, Membership, Vote};
use wf_ports::consensus::log::EntryId;

use super::{Config, Proposal};

const BLANK: u8 = 0;
const NORMAL: u8 = 1;
const MEMBERSHIP: u8 = 2;

fn invalid(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("malformed {what}"))
}

pub(super) fn entry_id(log_id: &LogIdOf<Config>) -> EntryId {
    EntryId {
        term: log_id.leader_id.term,
        node: log_id.leader_id.node_id,
        index: log_id.index,
    }
}

pub(super) fn log_id(id: EntryId) -> LogIdOf<Config> {
    LogId::new(
        LeaderId {
            term: id.term,
            node_id: id.node,
        },
        id.index,
    )
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn put_ids(out: &mut Vec<u8>, ids: &BTreeSet<u64>) -> Option<()> {
    out.extend_from_slice(&u32::try_from(ids.len()).ok()?.to_be_bytes());
    for id in ids {
        put_u64(out, *id);
    }
    Some(())
}

/// An entry's payload as bytes: a proposal's own, shared.
pub(super) fn encode(entry: &EntryOf<Config>) -> io::Result<Arc<[u8]>> {
    match &entry.payload {
        EntryPayload::Blank => Ok(Arc::from([BLANK].as_slice())),
        EntryPayload::Normal(proposal) => Ok(Arc::clone(proposal.entry())),
        EntryPayload::Membership(membership) => {
            let mut out = vec![MEMBERSHIP];
            put_membership(&mut out, membership)?;
            Ok(out.into())
        }
    }
}

/// The bytes of a proposal's entry: its kind, then `parts` one after
/// another, written once into the shared allocation.
pub(super) fn normal(parts: &[&[u8]]) -> Arc<[u8]> {
    let kind = [NORMAL];
    let all = || std::iter::once(kind.as_slice()).chain(parts.iter().copied());
    let length = all().fold(0_usize, |length, part| length.saturating_add(part.len()));
    let mut bytes: Arc<[u8]> = std::iter::repeat_n(0, length).collect();
    let Some(mut rest) = Arc::get_mut(&mut bytes) else {
        // A fresh allocation has no other owner; this is never taken.
        return all().collect::<Vec<_>>().concat().into();
    };
    for part in all() {
        let Some((head, tail)) = std::mem::take(&mut rest).split_at_mut_checked(part.len()) else {
            break;
        };
        head.copy_from_slice(part);
        rest = tail;
    }
    bytes
}

/// A membership: its joint configurations, each a count and its voters,
/// then every member.
pub(super) fn put_membership(
    out: &mut Vec<u8>,
    membership: &MembershipOf<Config>,
) -> io::Result<()> {
    let configs = membership.get_joint_config();
    out.extend_from_slice(
        &u32::try_from(configs.len())
            .map_err(|_| invalid("membership"))?
            .to_be_bytes(),
    );
    for config in configs {
        put_ids(out, config).ok_or_else(|| invalid("membership"))?;
    }
    let members: BTreeSet<u64> = membership.nodes().map(|(id, ())| *id).collect();
    put_ids(out, &members).ok_or_else(|| invalid("membership"))
}

struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (head, rest) = self.0.split_first_chunk::<N>()?;
        self.0 = rest;
        Some(*head)
    }

    fn ids(&mut self) -> Option<BTreeSet<u64>> {
        let count = u32::from_be_bytes(self.take()?);
        (0..count)
            .map(|_| Some(u64::from_be_bytes(self.take()?)))
            .collect()
    }
}

pub(super) fn membership(bytes: &[u8]) -> Option<MembershipOf<Config>> {
    let mut reader = Reader(bytes);
    let count = u32::from_be_bytes(reader.take()?);
    let configs = (0..count)
        .map(|_| reader.ids())
        .collect::<Option<Vec<_>>>()?;
    let members = reader.ids()?;
    reader.0.is_empty().then_some(())?;
    Membership::new(configs, members).ok()
}

/// The entry with `id` whose payload is `bytes`; a proposal shares them.
pub(super) fn decode(id: EntryId, bytes: &Arc<[u8]>) -> io::Result<EntryOf<Config>> {
    let (&kind, rest) = bytes.split_first().ok_or_else(|| invalid("entry"))?;
    let payload = match kind {
        BLANK if rest.is_empty() => EntryPayload::Blank,
        NORMAL => EntryPayload::Normal(Proposal::from_entry(Arc::clone(bytes))),
        MEMBERSHIP => {
            EntryPayload::Membership(membership(rest).ok_or_else(|| invalid("membership"))?)
        }
        _ => return Err(invalid("entry")),
    };
    Ok(openraft::Entry {
        log_id: log_id(id),
        payload,
    })
}

pub(super) fn vote_bytes(vote: &VoteOf<Config>) -> [u8; 17] {
    let [t0, t1, t2, t3, t4, t5, t6, t7] = vote.leader_id.term.to_be_bytes();
    let [n0, n1, n2, n3, n4, n5, n6, n7] = vote.leader_id.node_id.to_be_bytes();
    [
        t0,
        t1,
        t2,
        t3,
        t4,
        t5,
        t6,
        t7,
        n0,
        n1,
        n2,
        n3,
        n4,
        n5,
        n6,
        n7,
        u8::from(vote.committed),
    ]
}

pub(super) fn vote(bytes: &[u8]) -> io::Result<VoteOf<Config>> {
    let mut reader = Reader(bytes);
    let term = reader.take().map(u64::from_be_bytes);
    let node = reader.take().map(u64::from_be_bytes);
    let committed = reader.take::<1>().map(|[byte]| byte);
    match (term, node, committed, reader.0.is_empty()) {
        (Some(term), Some(node), Some(0), true) => Ok(Vote::new(term, node)),
        (Some(term), Some(node), Some(1), true) => Ok(Vote::new_committed(term, node)),
        _ => Err(invalid("vote")),
    }
}
