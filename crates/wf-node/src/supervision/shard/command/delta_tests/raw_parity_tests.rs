//! Raw-encoder parity and single-shard proposal routing tests for compact
//! delta WAL records.

use wf_application::commands::queue::Partition;

use super::super::peek::{ProposalRoute, single_shard_proposal};
use super::super::{DeltaLogged, Logged, RoundLog};
use super::{route_16, route_bytes_16, sample_deltas};
use crate::supervision::shard::sink;

fn push_delta_raw(round: &mut RoundLog, delta: &DeltaLogged) {
    match delta {
        DeltaLogged::ExtendLease {
            now,
            partition,
            id,
            token,
            fence,
            lease_ms,
        } => {
            round.push_extend_lease_raw(*now, partition, id, token, *fence, *lease_ms);
        }
        DeltaLogged::Transition {
            now,
            partition,
            id,
            from,
            to,
            fence,
            token,
            run_at,
        } => {
            round.push_transition_raw(
                *now,
                partition,
                id,
                (from, to, *fence),
                (token.as_deref(), *run_at),
            );
        }
        DeltaLogged::Fail {
            now,
            partition,
            id,
            token,
            fence,
            error,
        } => {
            round.push_fail_raw(*now, partition, id, token, *fence, error.as_deref());
        }
        DeltaLogged::Retry {
            now,
            partition,
            id,
            token,
            fence,
            run_at,
            error,
        } => {
            round.push_retry_raw(
                *now,
                partition,
                id,
                (token, *fence, *run_at),
                error.as_deref(),
            );
        }
        DeltaLogged::Cancel {
            now,
            partition,
            id,
            fence,
            token,
            reason,
        } => {
            round.push_cancel_raw(
                *now,
                partition,
                id,
                *fence,
                token.as_deref(),
                reason.as_deref(),
            );
        }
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
        } => {
            round.push_step_continue_raw(
                *now,
                partition,
                id,
                (from, to, token),
                (*fence, *lease_ms, worker.as_deref()),
            );
        }
        DeltaLogged::Signal { .. }
        | DeltaLogged::ClaimCredited { .. }
        | DeltaLogged::StartAndClaim { .. }
        | DeltaLogged::Limit(_) => push_signal_or_credit_raw(round, delta),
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
        } => {
            round.push_signal_raw(
                *now,
                partition,
                id,
                signal,
                transition_to.as_deref(),
                *run_at,
            );
        }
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
        DeltaLogged::StartAndClaim {
            now,
            partition,
            id,
            flow_type,
            state,
            worker,
            lease_ms,
            payload,
            priority,
        } => round.push_start_and_claim_raw(
            *now,
            partition,
            id,
            (flow_type, state, worker),
            (*lease_ms, *priority),
            payload.as_deref(),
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
