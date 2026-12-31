//! A change's record is encoded into a buffer of its exact size, so a big
//! value waiting to be written takes its own bytes and no more (ADR-032),
//! and still reads back as the change.

use wf_application::commands::queue::Partition;

use super::super::sink;
use super::{Logged, Restored};

const BIG: usize = 2 * 1024 * 1024;

fn partition() -> Partition {
    Partition::parse(b"tenant")
}

fn big() -> Vec<u8> {
    vec![7_u8; BIG]
}

fn create() -> Logged {
    Logged::Create {
        now: 1,
        partition: partition(),
        id: b"flow-1".to_vec(),
        flow_type: b"jobs".to_vec(),
        state: b"ready".to_vec(),
        run_at: Some(5),
        payload: Some(big()),
        priority: 2,
    }
}

fn put() -> Logged {
    Logged::Put {
        partition: partition(),
        image: big(),
    }
}

/// One change of each kind, every value field big.
fn changes() -> Vec<Logged> {
    vec![
        create(),
        Logged::Claim {
            now: 2,
            partition: partition(),
            id: b"flow-1".to_vec(),
            expected_state: b"ready".to_vec(),
            worker: b"worker-1".to_vec(),
            token: b"token-1".to_vec(),
            lease_ms: 30_000,
            reclaim: true,
        },
        Logged::Complete {
            now: 3,
            partition: partition(),
            id: b"flow-1".to_vec(),
            token: b"token-1".to_vec(),
            fence: 4,
            result: Some(big()),
        },
        Logged::Expire {
            now: 4,
            keys: vec![(partition(), b"flow-1".to_vec())],
        },
        Logged::Marker {
            snapshot: 5,
            shard: 2,
        },
        put(),
        Logged::Group(vec![put(), create(), Logged::Group(vec![put()])]),
        Logged::Policy {
            flow_type: b"jobs".to_vec(),
            generation: 3,
            policy: big(),
        },
        Logged::Shared {
            partition: partition(),
            reference: b"ref-1".to_vec(),
            bytes: big(),
            expires_at: Some(9),
        },
        Logged::Governance {
            partition: partition(),
            kind: 1,
            name: b"name".to_vec(),
            value: Some(big()),
        },
        Logged::Level(2),
        Logged::Restored(Box::new(Restored {
            partition: partition(),
            until: 7,
            pack: b"01a2".to_vec(),
            image: big(),
            values: vec![(b"ref-1".to_vec(), big()), (b"ref-2".to_vec(), Vec::new())],
            held: vec![b"ref-2".to_vec()],
        })),
        Logged::Unnamed {
            partition: Partition::parse(b"p1"),
            id: b"flow-1".to_vec(),
            versions: vec![(b'p', Vec::new(), 7), (b'n', b"terms".to_vec(), 8)],
        },
    ]
}

/// Every kind of record has the format level that brought it (ADR-047), so
/// none goes in a group's log unseen by the gate: the kinds 0.2.8 to 0.2.10
/// write are level 1, and any kind added since needs a newer one. Kinds that
/// were withdrawn, and any other byte, have none.
#[test]
fn every_kind_of_record_has_the_level_that_brought_it() -> Result<(), String> {
    for kind in 0..=u8::MAX {
        let expected = match kind {
            1..=12 | 16..=28 => Some(1),
            29 => Some(2),
            30 => Some(5),
            31 => Some(6),
            _ => None,
        };
        let level = super::kind::level(kind);
        if level != expected {
            return Err(format!("kind {kind}: level {level:?}, not {expected:?}"));
        }
        if level.is_some_and(|level| level > wf_consensus::group::NEWEST) {
            return Err(format!("kind {kind} is past the newest level"));
        }
    }
    for change in changes() {
        let encoded = change.encode().ok_or("not encoded")?;
        let kind = encoded.first().copied().ok_or("empty")?;
        super::kind::level(kind).ok_or_else(|| format!("kind {kind} has no level"))?;
    }
    Ok(())
}

#[test]
fn every_change_is_encoded_into_a_buffer_of_its_exact_size() -> Result<(), String> {
    for (kind, change) in changes().into_iter().enumerate() {
        let encoded = change.encode().ok_or("not encoded")?;
        if encoded.capacity() != encoded.len() {
            return Err(format!(
                "change {kind}: {} bytes held in a buffer of {}",
                encoded.len(),
                encoded.capacity()
            ));
        }
        if Logged::decode(&encoded).as_ref() != Some(&change) {
            return Err(format!("change {kind} does not read back"));
        }
    }
    Ok(())
}

#[test]
fn a_rounds_proposal_is_encoded_into_a_buffer_of_its_exact_size() -> Result<(), String> {
    let round = changes();
    let body = sink::proposal(&round).ok_or("not encoded")?;
    if body.capacity() != body.len() {
        return Err(format!(
            "{} bytes held in a buffer of {}",
            body.len(),
            body.capacity()
        ));
    }
    let records = sink::records(&body).ok_or("no records")?;
    let decoded: Option<Vec<Logged>> = records
        .iter()
        .map(|record| Logged::decode(record))
        .collect();
    if decoded != Some(round) {
        return Err("the proposal does not read back as the round".into());
    }
    Ok(())
}

/// The fast path's records, each with its change: every optional field
/// absent and present, empty and not, a claim and a reclaim.
fn fast_records() -> Vec<(Vec<u8>, Logged)> {
    let mut cases = Vec::new();
    for (run_at, payload) in [
        (None, None),
        (Some(5), Some(vec![])),
        (Some(0), Some(big())),
    ] {
        let change = Logged::Create {
            now: 1,
            partition: partition(),
            id: b"flow-1".to_vec(),
            flow_type: b"jobs".to_vec(),
            state: b"ready".to_vec(),
            run_at,
            payload: payload.clone(),
            priority: 2,
        };
        let shape = (b"jobs".as_slice(), b"ready".as_slice(), run_at, 2);
        let raw =
            super::raw::encode_create_raw(1, &partition(), b"flow-1", shape, payload.as_deref());
        cases.push((raw.unwrap_or_default(), change));
    }
    for reclaim in [false, true] {
        let change = Logged::Claim {
            now: 2,
            partition: partition(),
            id: b"flow-1".to_vec(),
            expected_state: b"ready".to_vec(),
            worker: b"worker-1".to_vec(),
            token: b"token-1".to_vec(),
            lease_ms: 30_000,
            reclaim,
        };
        let fields = (
            b"ready".as_slice(),
            b"worker-1".as_slice(),
            b"token-1".as_slice(),
        );
        let raw = super::encode_claim_raw(2, &partition(), b"flow-1", fields, 30_000, reclaim);
        cases.push((raw.unwrap_or_default(), change));
    }
    for result in [None, Some(vec![]), Some(big())] {
        let change = Logged::Complete {
            now: 3,
            partition: partition(),
            id: b"flow-1".to_vec(),
            token: b"token-1".to_vec(),
            fence: 4,
            result: result.clone(),
        };
        let raw = super::raw::encode_complete_raw(
            3,
            &partition(),
            b"flow-1",
            b"token-1",
            4,
            result.as_deref(),
        );
        cases.push((raw.unwrap_or_default(), change));
    }
    cases
}

#[test]
fn a_fast_path_record_is_byte_for_byte_its_change() -> Result<(), String> {
    for (kind, (raw, change)) in fast_records().into_iter().enumerate() {
        if Some(&raw) != change.encode().as_ref() {
            return Err(format!("record {kind} differs from its change's encoding"));
        }
    }
    Ok(())
}

/// Pushes `fast` into `round` the way the shard does, then `then`.
fn round_of(then: Option<Logged>) -> super::RoundLog {
    let mut round = super::RoundLog::default();
    let shape = (b"jobs".as_slice(), b"ready".as_slice(), Some(5), 2);
    round.push_create_raw(1, &partition(), b"flow-1", shape, Some(b"p"));
    let fields = (
        b"ready".as_slice(),
        b"worker-1".as_slice(),
        b"token-1".as_slice(),
    );
    round.push_claim_raw(2, &partition(), b"flow-1", fields, 30_000, false);
    if let Some(change) = then {
        round.push(change);
    }
    round.push_complete_raw(3, &partition(), b"flow-1", b"token-1", 4, None);
    round
}

fn expected_round(then: Option<&Logged>) -> Option<Vec<Vec<u8>>> {
    let create = Logged::Create {
        now: 1,
        partition: partition(),
        id: b"flow-1".to_vec(),
        flow_type: b"jobs".to_vec(),
        state: b"ready".to_vec(),
        run_at: Some(5),
        payload: Some(b"p".to_vec()),
        priority: 2,
    };
    let claim = Logged::Claim {
        now: 2,
        partition: partition(),
        id: b"flow-1".to_vec(),
        expected_state: b"ready".to_vec(),
        worker: b"worker-1".to_vec(),
        token: b"token-1".to_vec(),
        lease_ms: 30_000,
        reclaim: false,
    };
    let complete = Logged::Complete {
        now: 3,
        partition: partition(),
        id: b"flow-1".to_vec(),
        token: b"token-1".to_vec(),
        fence: 4,
        result: None,
    };
    let mut records = vec![create.encode()?, claim.encode()?];
    if let Some(change) = then {
        records.push(change.encode()?);
    }
    records.push(complete.encode()?);
    Some(records)
}

#[test]
fn a_packed_round_holds_its_changes_records_in_order() -> Result<(), String> {
    let round = round_of(None);
    let packed: Vec<Vec<u8>> = round.raw_slices().map(<[u8]>::to_vec).collect();
    if !round.other.is_empty() || !round.has_create() {
        return Err("a fast-path round stays packed and knows it created".into());
    }
    if Some(packed) != expected_round(None) {
        return Err("the packed round differs from its changes' records".into());
    }
    let expected_proposal = {
        let expected = expected_round(None).ok_or("expected round")?;
        let mut body = Vec::new();
        for record in &expected {
            let len = u32::try_from(record.len()).map_err(|_| "len overflow")?;
            body.extend_from_slice(&len.to_be_bytes());
            body.extend_from_slice(record);
        }
        body
    };
    if round.raw_bytes != expected_proposal {
        return Err("inline framed round bytes differ from proposal encoding".into());
    }
    Ok(())
}

#[test]
fn a_mixed_round_keeps_its_records_in_order_in_logs_and_proposals() -> Result<(), String> {
    let marker = Logged::Marker {
        snapshot: 7,
        shard: 1,
    };
    let round = round_of(Some(marker.clone()));
    if round.raw_count != 0 || !round.has_create() {
        return Err("a mixed round moves its packed records ahead of the change".into());
    }
    let expected = expected_round(Some(&marker)).ok_or("not encoded")?;
    let taken = super::take_records(round.other.clone(), usize::MAX);
    if taken.as_ref() != Some(&expected)
        || super::shared::records(&round.other, usize::MAX) != taken
    {
        return Err("the mixed round's log records differ from its changes'".into());
    }
    let body = sink::proposal(&round.other).ok_or("no proposal")?;
    if sink::records(&body) != Some(expected) {
        return Err("the mixed round's proposal differs from its changes' records".into());
    }
    Ok(())
}

#[test]
fn an_expire_between_fast_records_keeps_the_round_flat() -> Result<(), String> {
    let expire = Logged::Expire {
        now: 4,
        keys: vec![(partition(), b"flow-0".to_vec())],
    };
    let round = round_of(Some(expire.clone()));
    if !round.other.is_empty() || round.raw_count != 4 || !round.has_create() {
        return Err("an Expire between fast records stays on the flat slab".into());
    }
    let expected = expected_round(Some(&expire)).ok_or("not encoded")?;
    let packed: Vec<Vec<u8>> = round.raw_slices().map(<[u8]>::to_vec).collect();
    if packed != expected {
        return Err("the flat round's records differ from its changes' records".into());
    }
    let mut framed = Vec::new();
    for record in &expected {
        let len = u32::try_from(record.len()).map_err(|_| "len overflow")?;
        framed.extend_from_slice(&len.to_be_bytes());
        framed.extend_from_slice(record);
    }
    if round.raw_bytes != framed {
        return Err("the flat round's bytes differ from the framed records".into());
    }
    let slice = round.raw_slices().nth(2).ok_or("no third record")?;
    if Logged::decode(slice).as_ref() != Some(&expire) {
        return Err("the flat Expire does not read back as the change".into());
    }
    Ok(())
}
