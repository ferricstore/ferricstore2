//! Codec, exact-size buffer, `RoundLog` raw-encoder parity, and zero-alloc
//! `peek_owner` routing tests for compact delta WAL records (`16..=21`).

use wf_application::commands::queue::{Partition, shard_for_slot};

use super::peek::{PeekOwner, ProposalRoute, peek_owner, single_shard_proposal};
use super::{DeltaLogged, Logged, RoundLog};
use crate::supervision::shard::sink;

fn route_16(partition: &Partition) -> usize {
    shard_for_slot(partition.slot(), 16).map_or(0, usize::from)
}

fn route_bytes_16(bytes: &[u8]) -> usize {
    shard_for_slot(Partition::slot_of_bytes(bytes), 16).map_or(0, usize::from)
}

fn sample_deltas() -> Vec<DeltaLogged> {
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
            partition: named,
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

fn push_delta_raw(round: &mut RoundLog, delta: &DeltaLogged) {
    match delta {
        DeltaLogged::ExtendLease {
            now,
            partition,
            id,
            token,
            fence,
            lease_ms,
        } => round.push_extend_lease_raw(*now, partition, id, token, *fence, *lease_ms),
        DeltaLogged::Transition {
            now,
            partition,
            id,
            from,
            to,
            fence,
            token,
            run_at,
        } => round.push_transition_raw(
            *now,
            partition,
            id,
            (from, to, *fence),
            (token.as_deref(), *run_at),
        ),
        DeltaLogged::Fail {
            now,
            partition,
            id,
            token,
            fence,
            error,
        } => round.push_fail_raw(*now, partition, id, token, *fence, error.as_deref()),
        DeltaLogged::Retry {
            now,
            partition,
            id,
            token,
            fence,
            run_at,
            error,
        } => round.push_retry_raw(
            *now,
            partition,
            id,
            (token, *fence, *run_at),
            error.as_deref(),
        ),
        DeltaLogged::Cancel {
            now,
            partition,
            id,
            fence,
            token,
            reason,
        } => round.push_cancel_raw(
            *now,
            partition,
            id,
            *fence,
            token.as_deref(),
            reason.as_deref(),
        ),
        DeltaLogged::StepContinue {
            now,
            partition,
            id,
            from,
            to,
            token,
            fence,
            lease_ms,
            worker,
        } => round.push_step_continue_raw(
            *now,
            partition,
            id,
            (from, to, token),
            (*fence, *lease_ms, worker.as_deref()),
        ),
        DeltaLogged::Signal { .. } | DeltaLogged::ClaimCredited { .. } | DeltaLogged::Limit(_) => {
            push_signal_or_credit_raw(round, delta);
        }
    }
}

fn push_signal_or_credit_raw(round: &mut RoundLog, delta: &DeltaLogged) {
    match delta {
        DeltaLogged::Signal {
            now,
            partition,
            id,
            signal,
            transition_to,
            run_at,
        } => round.push_signal_raw(
            *now,
            partition,
            id,
            signal,
            transition_to.as_deref(),
            *run_at,
        ),
        DeltaLogged::ClaimCredited {
            now,
            partition,
            id,
            expected_state,
            worker,
            token,
            lease_ms,
            reclaim,
            scope,
            shard_id,
            reservation_id,
        } => round.push_claim_credited_raw(
            *now,
            partition,
            id,
            (expected_state, worker, token),
            (*lease_ms, *reclaim),
            (scope, *shard_id, reservation_id),
        ),
        _ => {}
    }
}

#[test]
fn round_log_raw_delta_encoders_match_logged_encode_byte_for_byte() -> Result<(), String> {
    let mut round = RoundLog::default();
    let deltas = sample_deltas();
    for delta in &deltas {
        push_delta_raw(&mut round, delta);
    }
    let raw_items: Vec<&[u8]> = round.raw_slices().collect();
    if raw_items.len() != deltas.len() {
        return Err(format!("raw count {} != {}", raw_items.len(), deltas.len()));
    }
    for (idx, (raw, delta)) in raw_items.iter().zip(&deltas).enumerate() {
        let via_logged = Logged::Delta(delta.clone()).encode().ok_or("encode")?;
        if *raw != via_logged.as_slice() {
            return Err(format!("case {idx}: raw bytes differ from Logged::encode"));
        }
    }
    let same_part = Partition::Auto(7);
    let single_records = vec![
        Logged::Delta(DeltaLogged::ExtendLease {
            now: 1,
            partition: same_part.clone(),
            id: b"a".to_vec(),
            token: b"t".to_vec(),
            fence: 1,
            lease_ms: 1000,
        }),
        Logged::Delta(DeltaLogged::Cancel {
            now: 2,
            partition: same_part.clone(),
            id: b"a".to_vec(),
            fence: 1,
            token: Some(b"t".to_vec()),
            reason: None,
        }),
    ];
    let proposal = sink::proposal(&single_records).ok_or("proposal")?;
    if single_shard_proposal(&proposal, &route_bytes_16)
        != ProposalRoute::Single(route_16(&same_part))
    {
        return Err("single-shard delta proposal should route directly".into());
    }
    Ok(())
}
