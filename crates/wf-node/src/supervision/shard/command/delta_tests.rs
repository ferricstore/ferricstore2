//! Codec, exact-size buffer, `RoundLog` raw-encoder parity, and zero-alloc
//! `peek_owner` routing tests for compact delta WAL records (`16..=21`).

mod raw_parity_tests;

use wf_application::commands::queue::{Partition, shard_for_slot};

use super::peek::{PeekOwner, peek_owner};
use super::{DeltaLogged, Logged};

pub(super) fn route_16(partition: &Partition) -> usize {
    shard_for_slot(partition.slot(), 16).map_or(0, usize::from)
}

pub(super) fn route_bytes_16(bytes: &[u8]) -> usize {
    shard_for_slot(Partition::slot_of_bytes(bytes), 16).map_or(0, usize::from)
}

pub(super) fn sample_deltas() -> Vec<DeltaLogged> {
    let auto = Partition::Auto(7);
    let named = Partition::parse(b"tenant-delta");
    let mut deltas = sample_lifecycle_deltas(&auto, &named);
    deltas.extend(sample_signal_and_credit_deltas(auto, named));
    deltas
}

fn sample_lifecycle_deltas(auto: &Partition, named: &Partition) -> Vec<DeltaLogged> {
    vec![
        DeltaLogged::ExtendLease {
            now: 1001,
            partition: auto.clone(),
            id: b"f-ext".to_vec(),
            token: b"w1:1000:1".to_vec(),
            fence: 1,
            lease_ms: 30_000,
        },
        DeltaLogged::Transition {
            now: 1002,
            partition: named.clone(),
            id: b"f-tr1".to_vec(),
            from: b"running".to_vec(),
            to: b"stage2".to_vec(),
            fence: 2,
            token: Some(b"w1:1000:2".to_vec()),
            run_at: Some(2000),
        },
        DeltaLogged::Transition {
            now: 1003,
            partition: auto.clone(),
            id: b"f-tr2".to_vec(),
            from: b"stage2".to_vec(),
            to: b"stage3".to_vec(),
            fence: 2,
            token: None,
            run_at: None,
        },
        DeltaLogged::Fail {
            now: 1004,
            partition: named.clone(),
            id: b"f-fail".to_vec(),
            token: b"w1:1000:3".to_vec(),
            fence: 3,
            error: Some(b"boom".to_vec()),
        },
        DeltaLogged::Retry {
            now: 1005,
            partition: auto.clone(),
            id: b"f-retry".to_vec(),
            token: b"w1:1000:4".to_vec(),
            fence: 4,
            run_at: 5000,
            error: None,
        },
        DeltaLogged::Cancel {
            now: 1006,
            partition: named.clone(),
            id: b"f-cancel".to_vec(),
            fence: 5,
            token: None,
            reason: Some(b"stop".to_vec()),
        },
        DeltaLogged::StepContinue {
            now: 1007,
            partition: auto.clone(),
            id: b"f-step".to_vec(),
            from: b"s1".to_vec(),
            to: b"s2".to_vec(),
            token: b"w1:1000:6".to_vec(),
            fence: 6,
            lease_ms: 45_000,
            worker: Some(b"w1".to_vec()),
        },
    ]
}

fn sample_signal_and_credit_deltas(auto: Partition, named: Partition) -> Vec<DeltaLogged> {
    vec![
        DeltaLogged::Signal {
            now: 1008,
            partition: auto.clone(),
            id: b"f-sig".to_vec(),
            signal: b"ping".to_vec(),
            transition_to: None,
            run_at: None,
        },
        DeltaLogged::Signal {
            now: 1009,
            partition: named.clone(),
            id: b"f-sig2".to_vec(),
            signal: b"advance".to_vec(),
            transition_to: Some(b"ready".to_vec()),
            run_at: Some(2000),
        },
        DeltaLogged::ClaimCredited {
            now: 1010,
            partition: auto,
            id: b"f-cc1".to_vec(),
            expected_state: b"queued".to_vec(),
            worker: b"w1".to_vec(),
            token: b"w1:1010:1".to_vec(),
            lease_ms: 30_000,
            reclaim: false,
            scope: b"flow-running:jobs".to_vec(),
            shard_id: 3,
            reservation_id: b"res-1".to_vec(),
        },
        DeltaLogged::ClaimCredited {
            now: 1011,
            partition: named.clone(),
            id: b"f-cc2".to_vec(),
            expected_state: b"running".to_vec(),
            worker: b"w2".to_vec(),
            token: b"w2:1011:2".to_vec(),
            lease_ms: 45_000,
            reclaim: true,
            scope: b"flow-running:jobs".to_vec(),
            shard_id: 7,
            reservation_id: b"res-2".to_vec(),
        },
        DeltaLogged::StartAndClaim {
            now: 1012,
            partition: named,
            id: b"f-sc1".to_vec(),
            flow_type: b"jobs".to_vec(),
            state: b"step1".to_vec(),
            worker: b"w3".to_vec(),
            lease_ms: 30_000,
            payload: Some(b"hello".to_vec()),
            priority: 2,
        },
    ]
}

#[test]
fn delta_records_round_trip_exact_size_and_peek_owner() -> Result<(), String> {
    for (idx, delta) in sample_deltas().into_iter().enumerate() {
        let expected_shard = route_16(delta.partition());
        let logged = Logged::Delta(delta);
        let encoded = logged.encode().ok_or("encode failed")?;
        if encoded.capacity() != encoded.len() {
            return Err(format!(
                "case {idx}: len {} != cap {}",
                encoded.len(),
                encoded.capacity()
            ));
        }
        if Logged::decode(&encoded).as_ref() != Some(&logged) {
            return Err(format!("case {idx}: decode mismatch"));
        }
        if peek_owner(&encoded, &route_bytes_16) != PeekOwner::Shard(expected_shard) {
            return Err(format!("case {idx}: peek_owner mismatch"));
        }
        // Truncating any byte must fail decode.
        if let Some(short) = encoded.get(..encoded.len().saturating_sub(1))
            && Logged::decode(short).is_some()
        {
            return Err(format!("case {idx}: truncated delta decoded"));
        }
    }
    Ok(())
}

/// v0.2.0 (withdrawn 9 Dec, still published) logged key-value changes as
/// `KEY_SET` 13, `KEY_REMOVE` 14 and `KEY_EXPIRY` 15, with user keys and
/// values. A data directory it wrote must be refused, never replayed as
/// lifecycle changes, so no record may take those tags again.
#[test]
fn withdrawn_key_value_tags_never_decode() -> Result<(), String> {
    for delta in sample_deltas() {
        let mut bytes = Logged::Delta(delta).encode().ok_or("encode failed")?;
        for tag in 13..=15 {
            if let Some(first) = bytes.first_mut() {
                *first = tag;
            }
            if Logged::decode(&bytes).is_some() {
                return Err(format!("a record tagged {tag} decoded"));
            }
        }
    }
    // A v0.2.0 KEY_REMOVE, `[14][key length: u32][key]`, whose user key
    // spells the rest of a lifecycle record.
    let transition = |now| {
        Logged::Delta(DeltaLogged::Transition {
            now,
            partition: Partition::Auto(1),
            id: b"f".to_vec(),
            from: b"a".to_vec(),
            to: b"b".to_vec(),
            fence: 1,
            token: None,
            run_at: None,
        })
    };
    let probe = transition(0).encode().ok_or("encode failed")?;
    let length = u32::try_from(probe.len().saturating_sub(5)).map_err(|_| "too long")?;
    let spelled = transition(u64::from(length).wrapping_shl(32))
        .encode()
        .ok_or("encode failed")?;
    let mut key_remove = vec![14_u8];
    key_remove.extend_from_slice(&length.to_be_bytes());
    key_remove.extend_from_slice(spelled.get(5..).ok_or("short record")?);
    if Logged::decode(&key_remove).is_some() {
        return Err("a v0.2.0 KEY_REMOVE decoded as a lifecycle change".into());
    }
    Ok(())
}
