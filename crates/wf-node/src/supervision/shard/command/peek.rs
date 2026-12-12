//! Zero-allocation shard-owner peeking for raw logged records so replicated
//! followers can route committed proposals to shards in parallel without
//! serial `Logged::decode` on the Raft apply thread.

use std::sync::Arc;

use wf_application::commands::flow::governance::Kind;
use wf_application::commands::queue::Partition;

use super::super::ReplayItem;
use super::{
    CANCEL, CLAIM, COMPLETE, CREATE, EXTEND_LEASE, FAIL, GOVERNANCE, POLICY, PUT, RECLAIM, RETRY,
    Reader, SHARED, STEP_CONTINUE, TRANSITION,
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
        | STEP_CONTINUE => {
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

/// Iterates `(start, end, owner)` byte ranges of every record in a framed
/// proposal (`[u32_be len][record]...`); returns `None` on malformed framing.
pub(crate) fn proposal_record_owners(
    proposal: &[u8],
    route_partition: &impl Fn(&Partition) -> usize,
) -> Option<Vec<(usize, usize, PeekOwner)>> {
    let mut out = Vec::new();
    let mut pos = 0_usize;
    while let Some(tail) = proposal.get(pos..) {
        if tail.is_empty() {
            return Some(out);
        }
        let (prefix, after_len) = tail.split_first_chunk::<4>()?;
        let len = usize::try_from(u32::from_be_bytes(*prefix)).ok()?;
        let start = pos.checked_add(4)?;
        let end = start.checked_add(len)?;
        let record = after_len.get(..len)?;
        out.push((start, end, peek_owner(record, route_partition)));
        pos = end;
    }
    Some(out)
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
/// fast-pathing whole single-shard proposals and calling `decode_fallback`
/// only for multi-shard or special records (`Expire`/`Group`/`Run`).
pub(crate) fn route_proposals(
    shards: usize,
    proposals: Vec<Arc<[u8]>>,
    route_partition: &impl Fn(&Partition) -> usize,
    mut decode_fallback: impl FnMut(&[u8], &mut [Vec<super::Logged>]) -> Option<()>,
) -> Option<Vec<Vec<ReplayItem>>> {
    let mut per_shard: Vec<Vec<ReplayItem>> = (0..shards).map(|_| Vec::new()).collect();
    let mut decoded_tmp: Vec<Vec<super::Logged>> = Vec::new();
    for proposal in proposals {
        match single_shard_proposal(&proposal, route_partition) {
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
        for (start, end, owner) in proposal_record_owners(&proposal, route_partition)? {
            match owner {
                PeekOwner::Shard(shard) => {
                    per_shard.get_mut(shard)?.push(ReplayItem::RawSlice(
                        Arc::clone(&proposal),
                        start,
                        end,
                    ));
                }
                PeekOwner::Decode => {
                    let record = proposal.get(start..end)?;
                    decode_record(
                        shards,
                        record,
                        &mut decoded_tmp,
                        &mut per_shard,
                        &mut decode_fallback,
                    )?;
                }
            }
        }
    }
    Some(per_shard)
}

#[cfg(test)]
mod tests {
    use wf_application::commands::flow::governance::Kind;
    use wf_application::commands::queue::{Partition, shard_for_slot};

    use super::{PeekOwner, ProposalRoute, peek_owner, single_shard_proposal};
    use crate::supervision::shard::command::Logged;
    use crate::supervision::shard::sink;

    fn route_16(partition: &Partition) -> usize {
        shard_for_slot(partition.slot(), 16).map_or(0, usize::from)
    }

    fn expected_owner(change: &Logged) -> PeekOwner {
        let users = Kind::User.tag();
        match change {
            Logged::Policy { .. } => PeekOwner::Shard(0),
            Logged::Governance { kind, .. } if *kind == users => PeekOwner::Shard(0),
            Logged::Expire { .. } | Logged::Group(_) | Logged::Marker { .. } | Logged::Raw(_) => {
                PeekOwner::Decode
            }
            other => other
                .partition()
                .map_or(PeekOwner::Decode, |part| PeekOwner::Shard(route_16(part))),
        }
    }

    #[test]
    fn peek_owner_matches_full_decode_routing_across_every_variant() -> Result<(), String> {
        let auto = Partition::Auto(42);
        let named = Partition::parse(b"tenant-a");
        let cases = vec![
            Logged::Create {
                now: 1,
                partition: auto.clone(),
                id: b"f1".to_vec(),
                flow_type: b"jobs".to_vec(),
                state: b"queued".to_vec(),
                run_at: None,
                payload: Some(b"p".to_vec()),
                priority: 0,
            },
            Logged::Claim {
                now: 2,
                partition: named.clone(),
                id: b"f1".to_vec(),
                expected_state: b"queued".to_vec(),
                worker: b"w1".to_vec(),
                token: b"t1".to_vec(),
                lease_ms: 1000,
                reclaim: false,
            },
            Logged::Complete {
                now: 3,
                partition: auto.clone(),
                id: b"f1".to_vec(),
                token: b"t1".to_vec(),
                fence: 1,
                result: None,
            },
            Logged::Put {
                partition: named.clone(),
                image: b"img".to_vec(),
            },
            Logged::Shared {
                partition: auto.clone(),
                reference: b"r".to_vec(),
                bytes: b"v".to_vec(),
                expires_at: None,
            },
            Logged::Policy {
                flow_type: b"jobs".to_vec(),
                generation: 1,
                policy: b"pol".to_vec(),
            },
            Logged::Governance {
                partition: named.clone(),
                kind: Kind::User.tag(),
                name: b"alice".to_vec(),
                value: None,
            },
            Logged::Governance {
                partition: named.clone(),
                kind: Kind::User.tag().wrapping_add(1),
                name: b"rl".to_vec(),
                value: Some(b"v".to_vec()),
            },
            Logged::Expire {
                now: 4,
                keys: vec![(auto, b"f1".to_vec())],
            },
            Logged::Group(vec![Logged::Policy {
                flow_type: b"jobs".to_vec(),
                generation: 2,
                policy: b"p".to_vec(),
            }]),
        ];
        for (idx, change) in cases.into_iter().enumerate() {
            let encoded = change.encode().ok_or("encode failed")?;
            let peeked = peek_owner(&encoded, &route_16);
            let expected = expected_owner(&change);
            if peeked != expected {
                return Err(format!("case {idx}: peeked {peeked:?} != {expected:?}"));
            }
        }
        Ok(())
    }

    #[test]
    fn single_shard_proposal_detects_homogeneous_and_mixed_proposals() -> Result<(), String> {
        let p0 = Partition::Auto(0);
        let p1 = (1_u8..=255)
            .map(Partition::Auto)
            .find(|p| route_16(p) != route_16(&p0))
            .ok_or("distinct shard bucket")?;
        let same_records = vec![
            Logged::Create {
                now: 1,
                partition: p0.clone(),
                id: b"a".to_vec(),
                flow_type: b"t".to_vec(),
                state: b"s".to_vec(),
                run_at: None,
                payload: None,
                priority: 0,
            },
            Logged::Complete {
                now: 2,
                partition: p0.clone(),
                id: b"a".to_vec(),
                token: b"tok".to_vec(),
                fence: 1,
                result: None,
            },
        ];
        let same_body = sink::proposal(&same_records).ok_or("encode same")?;
        if single_shard_proposal(&same_body, &route_16) != ProposalRoute::Single(route_16(&p0)) {
            return Err("homogeneous proposal should resolve to single shard".into());
        }
        let mixed_records = vec![
            same_records.first().cloned().ok_or("missing")?,
            Logged::Complete {
                now: 2,
                partition: p1,
                id: b"b".to_vec(),
                token: b"tok".to_vec(),
                fence: 1,
                result: None,
            },
        ];
        let mixed_body = sink::proposal(&mixed_records).ok_or("encode mixed")?;
        if single_shard_proposal(&mixed_body, &route_16) != ProposalRoute::Mixed {
            return Err("mixed proposal should return Mixed".into());
        }
        let truncated = same_body
            .get(..same_body.len().saturating_sub(1))
            .ok_or("slice")?;
        if single_shard_proposal(truncated, &route_16) != ProposalRoute::Malformed {
            return Err("truncated proposal must return Malformed".into());
        }
        Ok(())
    }
}
