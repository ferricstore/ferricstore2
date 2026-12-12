//! Zero-allocation shard-owner peeking for raw logged records so replicated
//! followers can route committed proposals to shards in parallel without
//! serial `Logged::decode` on the Raft apply thread.

use std::sync::Arc;

use wf_application::commands::flow::governance::Kind;
use wf_application::commands::queue::Partition;
use wf_ports::consensus::log::CommittedProposal;

use super::super::ReplayItem;
use super::{
    CANCEL, CLAIM, CLAIM_CREDITED, COMPLETE, CREATE, EXTEND_LEASE, FAIL, GOVERNANCE, POLICY, PUT,
    RECLAIM, RECLAIM_CREDITED, RETRY, Reader, SHARED, SIGNAL, STEP_CONTINUE, TRANSITION,
};

/// Result of peeking a raw log record's owning shard without decoding fields.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PeekOwner {
    /// Record belongs to a single shard (routed from its partition or shard 0).
    Shard(usize),
    /// Record requires full decode (`Expire`, `Group`, `Run`, `Marker`, or malformed).
    Decode,
}

/// Classification of a framed proposal (`[u32_be len][record]...`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProposalRoute {
    /// Non-empty proposal where every record belongs to one shard.
    Single(usize),
    /// Empty proposal (no records).
    Empty,
    /// Records span multiple shards or contain a variant requiring decode.
    Mixed,
    /// Framing is truncated or has trailing bytes.
    Malformed,
}

/// Peeks the owning shard of a raw encoded [`super::Logged`] record without
/// allocating owned `Vec<u8>` fields.
pub(crate) fn peek_owner(
    record: &[u8],
    route_partition: &impl Fn(&Partition) -> usize,
) -> PeekOwner {
    let mut reader = Reader(record);
    let Ok(tag) = reader.u8() else {
        return PeekOwner::Decode;
    };
    match tag {
        CREATE | CLAIM | COMPLETE | RECLAIM | EXTEND_LEASE | TRANSITION | FAIL | RETRY | CANCEL
        | STEP_CONTINUE | SIGNAL | CLAIM_CREDITED | RECLAIM_CREDITED => {
            if reader.u64().is_err() {
                return PeekOwner::Decode;
            }
            let Ok(part_bytes) = reader.bin() else {
                return PeekOwner::Decode;
            };
            PeekOwner::Shard(route_partition(&Partition::parse(part_bytes)))
        }
        PUT | SHARED => {
            let Ok(part_bytes) = reader.bin() else {
                return PeekOwner::Decode;
            };
            PeekOwner::Shard(route_partition(&Partition::parse(part_bytes)))
        }
        POLICY => PeekOwner::Shard(0),
        GOVERNANCE => {
            let Ok(part_bytes) = reader.bin() else {
                return PeekOwner::Decode;
            };
            let Ok(kind) = reader.u8() else {
                return PeekOwner::Decode;
            };
            if kind == Kind::User.tag() {
                PeekOwner::Shard(0)
            } else {
                PeekOwner::Shard(route_partition(&Partition::parse(part_bytes)))
            }
        }
        _ => PeekOwner::Decode,
    }
}

/// Inspects a framed proposal (`[u32_be len][record]...`) to check whether
/// every record routes to the same single shard.
pub(crate) fn single_shard_proposal(
    proposal: &[u8],
    route_partition: &impl Fn(&Partition) -> usize,
) -> ProposalRoute {
    let mut cursor = proposal;
    let mut owner: Option<usize> = None;
    let mut mixed = false;
    while let Some((prefix, tail)) = cursor.split_first_chunk::<4>() {
        let Ok(len) = usize::try_from(u32::from_be_bytes(*prefix)) else {
            return ProposalRoute::Malformed;
        };
        let Some((record, rest)) = tail.split_at_checked(len) else {
            return ProposalRoute::Malformed;
        };
        cursor = rest;
        if mixed {
            continue;
        }
        match peek_owner(record, route_partition) {
            PeekOwner::Shard(shard) => match owner {
                None => owner = Some(shard),
                Some(prev) if prev == shard => {}
                Some(_) => mixed = true,
            },
            PeekOwner::Decode => mixed = true,
        }
    }
    if !cursor.is_empty() {
        return ProposalRoute::Malformed;
    }
    if mixed {
        ProposalRoute::Mixed
    } else {
        owner.map_or(ProposalRoute::Empty, ProposalRoute::Single)
    }
}

fn decode_record(
    shards: usize,
    record: &[u8],
    decoded_tmp: &mut Vec<Vec<super::Logged>>,
    per_shard: &mut [Vec<ReplayItem>],
    decode_fallback: &mut impl FnMut(&[u8], &mut [Vec<super::Logged>]) -> Option<()>,
) -> Option<()> {
    if decoded_tmp.is_empty() {
        decoded_tmp.resize_with(shards, Vec::new);
    }
    decode_fallback(record, decoded_tmp)?;
    for (bucket, target) in decoded_tmp.iter_mut().zip(per_shard.iter_mut()) {
        if !bucket.is_empty() {
            target.extend(bucket.drain(..).map(ReplayItem::Decoded));
        }
    }
    Some(())
}

/// Routes framed committed proposals into per-shard [`ReplayItem`] buckets,
/// fast-pathing whole single-shard proposals and streaming mixed proposals
/// without intermediate owner vectors; calls `decode_fallback` only for
/// special records (`Expire`/`Group`/`Run`).
pub(crate) fn route_proposals(
    shards: usize,
    proposals: Vec<CommittedProposal>,
    route_partition: &impl Fn(&Partition) -> usize,
    mut decode_fallback: impl FnMut(&[u8], &mut [Vec<super::Logged>]) -> Option<()>,
) -> Option<Vec<Vec<ReplayItem>>> {
    let mut per_shard: Vec<Vec<ReplayItem>> = (0..shards).map(|_| Vec::new()).collect();
    let mut decoded_tmp: Vec<Vec<super::Logged>> = Vec::new();
    for proposal in proposals {
        let body = proposal.as_slice();
        match single_shard_proposal(body, route_partition) {
            ProposalRoute::Empty => continue,
            ProposalRoute::Malformed => return None,
            ProposalRoute::Single(shard) => {
                per_shard
                    .get_mut(shard)?
                    .push(ReplayItem::WholeProposal(proposal));
                continue;
            }
            ProposalRoute::Mixed => {}
        }
        let (buf, base_offset) = proposal.parts();
        let mut pos = 0_usize;
        while let Some(tail) = body.get(pos..) {
            if tail.is_empty() {
                break;
            }
            let (prefix, after_len) = tail.split_first_chunk::<4>()?;
            let len = usize::try_from(u32::from_be_bytes(*prefix)).ok()?;
            let start = pos.checked_add(4)?;
            let end = start.checked_add(len)?;
            let record = after_len.get(..len)?;
            match peek_owner(record, route_partition) {
                PeekOwner::Shard(shard) => {
                    let abs_start = base_offset.checked_add(start)?;
                    let abs_end = base_offset.checked_add(end)?;
                    per_shard.get_mut(shard)?.push(ReplayItem::RawSlice(
                        Arc::clone(buf),
                        abs_start,
                        abs_end,
                    ));
                }
                PeekOwner::Decode => {
                    decode_record(
                        shards,
                        record,
                        &mut decoded_tmp,
                        &mut per_shard,
                        &mut decode_fallback,
                    )?;
                }
            }
            pos = end;
        }
    }
    Some(per_shard)
}

#[cfg(test)]
mod tests;
