//! Unit tests for zero-allocation shard peeking and proposal routing.

use wf_application::commands::flow::governance::Kind;
use wf_application::commands::queue::{Partition, shard_for_slot};
use wf_ports::consensus::log::CommittedProposal;

use super::{
    PeekOwner, ProposalRoute, ReplayItem, peek_owner, route_proposals, single_shard_proposal,
};
use crate::supervision::shard::command::{Logged, Restored};
use crate::supervision::shard::sink;

fn route_16(partition: &Partition) -> usize {
    shard_for_slot(partition.slot(), 16).map_or(0, usize::from)
}

fn route_bytes_16(bytes: &[u8]) -> usize {
    shard_for_slot(Partition::slot_of_bytes(bytes), 16).map_or(0, usize::from)
}

fn expected_owner(change: &Logged) -> PeekOwner {
    match change {
        Logged::Governance { kind, .. } if [Kind::User.tag(), Kind::Pack.tag()].contains(kind) => {
            PeekOwner::Shard(0)
        }
        // A policy is for every shard.
        Logged::Policy { .. }
        | Logged::Expire { .. }
        | Logged::Group(_)
        | Logged::Marker { .. }
        | Logged::Raw(_) => PeekOwner::Decode,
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
        Logged::Restored(Box::new(Restored {
            partition: named.clone(),
            until: 7,
            pack: b"01a2".to_vec(),
            image: b"img".to_vec(),
            values: Vec::new(),
            held: Vec::new(),
        })),
        Logged::Unnamed {
            partition: named.clone(),
            id: b"f1".to_vec(),
            versions: vec![(b'p', Vec::new(), 7)],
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
            kind: Kind::Pack.tag(),
            name: b"0192e1a0".to_vec(),
            value: Some(b"v".to_vec()),
        },
        Logged::Governance {
            partition: named.clone(),
            kind: Kind::Limit.tag(),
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
        let peeked = peek_owner(&encoded, &route_bytes_16);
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
    if single_shard_proposal(&same_body, &route_bytes_16) != ProposalRoute::Single(route_16(&p0)) {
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
    if single_shard_proposal(&mixed_body, &route_bytes_16) != ProposalRoute::Mixed {
        return Err("mixed proposal should return Mixed".into());
    }
    let truncated = same_body
        .get(..same_body.len().saturating_sub(1))
        .ok_or("slice")?;
    if single_shard_proposal(truncated, &route_bytes_16) != ProposalRoute::Malformed {
        return Err("truncated proposal must return Malformed".into());
    }
    Ok(())
}

#[test]
fn route_proposals_preserves_zero_copy_slice_offsets_for_mixed_proposals() -> Result<(), String> {
    let p0 = Partition::Auto(0);
    let p1 = (1_u8..=255)
        .map(Partition::Auto)
        .find(|p| route_16(p) != route_16(&p0))
        .ok_or("distinct shard bucket")?;
    let r0 = Logged::Complete {
        now: 1,
        partition: p0.clone(),
        id: b"a".to_vec(),
        token: b"t".to_vec(),
        fence: 1,
        result: None,
    };
    let r1 = Logged::Complete {
        now: 2,
        partition: p1.clone(),
        id: b"b".to_vec(),
        token: b"t".to_vec(),
        fence: 1,
        result: None,
    };
    let mut framed = vec![0xAA; 9];
    framed.extend_from_slice(&sink::proposal(&[r0.clone(), r1.clone()]).ok_or("encode")?);
    let proposal = CommittedProposal::from_entry_bytes(framed.into(), 9);
    let routed =
        route_proposals(16, vec![proposal], &route_bytes_16, |_, _| Some(())).ok_or("route")?;
    let (s0, s1) = (route_16(&p0), route_16(&p1));
    for (shard, expected) in [(s0, &r0), (s1, &r1)] {
        match routed.get(shard).and_then(|v| v.first()) {
            Some(ReplayItem::RawSlice(slice)) => {
                if slice.as_slice() != expected.encode().as_deref().unwrap_or_default() {
                    return Err(format!("shard {shard} raw slice mismatch"));
                }
            }
            _ => return Err(format!("unexpected shard {shard} replay item")),
        }
    }
    Ok(())
}
