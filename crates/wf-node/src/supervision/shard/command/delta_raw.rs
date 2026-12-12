//! Direct exact-size framed encoders appending compact delta WAL records
//! (`16..=21`) straight into [`RoundLog`]'s flat slab.

use wf_application::commands::queue::Partition;

use super::raw::{checked_opt_bin, write_head, write_len_bytes};
use super::{
    CANCEL, CLAIM_CREDITED, EXTEND_LEASE, FAIL, RECLAIM_CREDITED, RETRY, RoundLog, SIGNAL,
    STEP_CONTINUE, TRANSITION,
};

#[inline]
fn write_opt_bin_checked(out: &mut Vec<u8>, checked: Option<(u32, &[u8])>) {
    match checked {
        None => out.push(0),
        Some((len, bytes)) => {
            let [l0, l1, l2, l3] = len.to_be_bytes();
            out.extend_from_slice(&[1, l0, l1, l2, l3]);
            out.extend_from_slice(bytes);
        }
    }
}

fn write_extend_lease_raw(
    (out, framed): (&mut Vec<u8>, bool),
    (now, partition, id): (u64, &Partition, &[u8]),
    token: &[u8],
    fence: u64,
    lease_ms: u64,
) -> Option<()> {
    let part = partition.name();
    let tok_len = u32::try_from(token.len()).ok()?;
    let size = 37_usize
        .checked_add(part.len())?
        .checked_add(id.len())?
        .checked_add(token.len())?;
    write_head(out, (framed, size), (EXTEND_LEASE, now), (part, id))?;
    write_len_bytes(out, tok_len, token);
    out.extend_from_slice(&fence.to_be_bytes());
    out.extend_from_slice(&lease_ms.to_be_bytes());
    Some(())
}

fn write_transition_raw(
    (out, framed): (&mut Vec<u8>, bool),
    (now, partition, id): (u64, &Partition, &[u8]),
    (from, to, fence): (&[u8], &[u8], u64),
    (token, run_at): (Option<&[u8]>, Option<u64>),
) -> Option<()> {
    let part = partition.name();
    let from_len = u32::try_from(from.len()).ok()?;
    let to_len = u32::try_from(to.len()).ok()?;
    let (opt_tok, checked_tok) = checked_opt_bin(token)?;
    let opt_run = if run_at.is_some() { 9_usize } else { 1 };
    let size = 33_usize
        .checked_add(part.len())?
        .checked_add(id.len())?
        .checked_add(from.len())?
        .checked_add(to.len())?
        .checked_add(opt_tok)?
        .checked_add(opt_run)?;
    write_head(out, (framed, size), (TRANSITION, now), (part, id))?;
    write_len_bytes(out, from_len, from);
    write_len_bytes(out, to_len, to);
    out.extend_from_slice(&fence.to_be_bytes());
    write_opt_bin_checked(out, checked_tok);
    match run_at {
        None => out.push(0),
        Some(at) => {
            let [a0, a1, a2, a3, a4, a5, a6, a7] = at.to_be_bytes();
            out.extend_from_slice(&[1, a0, a1, a2, a3, a4, a5, a6, a7]);
        }
    }
    Some(())
}

fn write_fail_raw(
    (out, framed): (&mut Vec<u8>, bool),
    (now, partition, id): (u64, &Partition, &[u8]),
    token: &[u8],
    fence: u64,
    error: Option<&[u8]>,
) -> Option<()> {
    let part = partition.name();
    let tok_len = u32::try_from(token.len()).ok()?;
    let (opt_err, checked_err) = checked_opt_bin(error)?;
    let size = 29_usize
        .checked_add(part.len())?
        .checked_add(id.len())?
        .checked_add(token.len())?
        .checked_add(opt_err)?;
    write_head(out, (framed, size), (FAIL, now), (part, id))?;
    write_len_bytes(out, tok_len, token);
    out.extend_from_slice(&fence.to_be_bytes());
    write_opt_bin_checked(out, checked_err);
    Some(())
}

fn write_retry_raw(
    (out, framed): (&mut Vec<u8>, bool),
    (now, partition, id): (u64, &Partition, &[u8]),
    (token, fence, run_at): (&[u8], u64, u64),
    error: Option<&[u8]>,
) -> Option<()> {
    let part = partition.name();
    let tok_len = u32::try_from(token.len()).ok()?;
    let (opt_err, checked_err) = checked_opt_bin(error)?;
    let size = 37_usize
        .checked_add(part.len())?
        .checked_add(id.len())?
        .checked_add(token.len())?
        .checked_add(opt_err)?;
    write_head(out, (framed, size), (RETRY, now), (part, id))?;
    write_len_bytes(out, tok_len, token);
    out.extend_from_slice(&fence.to_be_bytes());
    out.extend_from_slice(&run_at.to_be_bytes());
    write_opt_bin_checked(out, checked_err);
    Some(())
}

fn write_cancel_raw(
    (out, framed): (&mut Vec<u8>, bool),
    (now, partition, id): (u64, &Partition, &[u8]),
    fence: u64,
    token: Option<&[u8]>,
    reason: Option<&[u8]>,
) -> Option<()> {
    let part = partition.name();
    let (opt_tok, checked_tok) = checked_opt_bin(token)?;
    let (opt_reason, checked_reason) = checked_opt_bin(reason)?;
    let size = 25_usize
        .checked_add(part.len())?
        .checked_add(id.len())?
        .checked_add(opt_tok)?
        .checked_add(opt_reason)?;
    write_head(out, (framed, size), (CANCEL, now), (part, id))?;
    out.extend_from_slice(&fence.to_be_bytes());
    write_opt_bin_checked(out, checked_tok);
    write_opt_bin_checked(out, checked_reason);
    Some(())
}

fn write_step_continue_raw(
    (out, framed): (&mut Vec<u8>, bool),
    (now, partition, id): (u64, &Partition, &[u8]),
    (from, to, token): (&[u8], &[u8], &[u8]),
    (fence, lease_ms, worker): (u64, u64, Option<&[u8]>),
) -> Option<()> {
    let part = partition.name();
    let from_len = u32::try_from(from.len()).ok()?;
    let to_len = u32::try_from(to.len()).ok()?;
    let lease_len = u32::try_from(token.len()).ok()?;
    let (opt_worker, checked_worker) = checked_opt_bin(worker)?;
    let size = 45_usize
        .checked_add(part.len())?
        .checked_add(id.len())?
        .checked_add(from.len())?
        .checked_add(to.len())?
        .checked_add(token.len())?
        .checked_add(opt_worker)?;
    write_head(out, (framed, size), (STEP_CONTINUE, now), (part, id))?;
    write_len_bytes(out, from_len, from);
    write_len_bytes(out, to_len, to);
    write_len_bytes(out, lease_len, token);
    out.extend_from_slice(&fence.to_be_bytes());
    out.extend_from_slice(&lease_ms.to_be_bytes());
    write_opt_bin_checked(out, checked_worker);
    Some(())
}

fn write_signal_raw(
    (out, framed): (&mut Vec<u8>, bool),
    (now, partition, id): (u64, &Partition, &[u8]),
    signal: &[u8],
    transition_to: Option<&[u8]>,
    run_at: Option<u64>,
) -> Option<()> {
    let part = partition.name();
    let sig_len = u32::try_from(signal.len()).ok()?;
    let (opt_to, checked_to) = checked_opt_bin(transition_to)?;
    let opt_run = if run_at.is_some() { 9_usize } else { 1 };
    let size = 21_usize
        .checked_add(part.len())?
        .checked_add(id.len())?
        .checked_add(signal.len())?
        .checked_add(opt_to)?
        .checked_add(opt_run)?;
    write_head(out, (framed, size), (SIGNAL, now), (part, id))?;
    write_len_bytes(out, sig_len, signal);
    write_opt_bin_checked(out, checked_to);
    match run_at {
        None => out.push(0),
        Some(at) => {
            let [a0, a1, a2, a3, a4, a5, a6, a7] = at.to_be_bytes();
            out.extend_from_slice(&[1, a0, a1, a2, a3, a4, a5, a6, a7]);
        }
    }
    Some(())
}

impl RoundLog {
    pub(crate) fn push_extend_lease_raw(
        &mut self,
        now: u64,
        partition: &Partition,
        id: &[u8],
        token: &[u8],
        fence: u64,
        lease_ms: u64,
    ) {
        self.push_raw(false, |out, framed| {
            write_extend_lease_raw((out, framed), (now, partition, id), token, fence, lease_ms)
        });
    }

    pub(crate) fn push_transition_raw(
        &mut self,
        now: u64,
        partition: &Partition,
        id: &[u8],
        fields: (&[u8], &[u8], u64),
        opt: (Option<&[u8]>, Option<u64>),
    ) {
        self.push_raw(false, |out, framed| {
            write_transition_raw((out, framed), (now, partition, id), fields, opt)
        });
    }

    pub(crate) fn push_fail_raw(
        &mut self,
        now: u64,
        partition: &Partition,
        id: &[u8],
        token: &[u8],
        fence: u64,
        error: Option<&[u8]>,
    ) {
        self.push_raw(false, |out, framed| {
            write_fail_raw((out, framed), (now, partition, id), token, fence, error)
        });
    }

    pub(crate) fn push_retry_raw(
        &mut self,
        now: u64,
        partition: &Partition,
        id: &[u8],
        fields: (&[u8], u64, u64),
        error: Option<&[u8]>,
    ) {
        self.push_raw(false, |out, framed| {
            write_retry_raw((out, framed), (now, partition, id), fields, error)
        });
    }

    pub(crate) fn push_cancel_raw(
        &mut self,
        now: u64,
        partition: &Partition,
        id: &[u8],
        fence: u64,
        token: Option<&[u8]>,
        reason: Option<&[u8]>,
    ) {
        self.push_raw(false, |out, framed| {
            write_cancel_raw((out, framed), (now, partition, id), fence, token, reason)
        });
    }

    pub(crate) fn push_step_continue_raw(
        &mut self,
        now: u64,
        partition: &Partition,
        id: &[u8],
        names: (&[u8], &[u8], &[u8]),
        fields: (u64, u64, Option<&[u8]>),
    ) {
        self.push_raw(false, |out, framed| {
            write_step_continue_raw((out, framed), (now, partition, id), names, fields)
        });
    }

    pub(crate) fn push_signal_raw(
        &mut self,
        now: u64,
        partition: &Partition,
        id: &[u8],
        signal: &[u8],
        transition_to: Option<&[u8]>,
        run_at: Option<u64>,
    ) {
        self.push_raw(false, |out, framed| {
            write_signal_raw(
                (out, framed),
                (now, partition, id),
                signal,
                transition_to,
                run_at,
            )
        });
    }

    pub(crate) fn push_claim_credited_raw(
        &mut self,
        now: u64,
        partition: &Partition,
        id: &[u8],
        fields: (&[u8], &[u8], &[u8]),
        (lease_ms, reclaim): (u64, bool),
        credit: (&[u8], u64, &[u8]),
    ) {
        self.push_raw(false, |out, framed| {
            write_claim_credited_raw(
                (out, framed),
                (now, partition, id),
                fields,
                (lease_ms, reclaim),
                credit,
            )
        });
    }
}

fn write_claim_credited_raw(
    (out, framed): (&mut Vec<u8>, bool),
    (now, partition, id): (u64, &Partition, &[u8]),
    (expected_state, worker, token): (&[u8], &[u8], &[u8]),
    (lease_ms, reclaim): (u64, bool),
    (scope, shard_id, reservation_id): (&[u8], u64, &[u8]),
) -> Option<()> {
    let part = partition.name();
    let state_len = u32::try_from(expected_state.len()).ok()?;
    let worker_len = u32::try_from(worker.len()).ok()?;
    let token_len = u32::try_from(token.len()).ok()?;
    let scope_len = u32::try_from(scope.len()).ok()?;
    let res_len = u32::try_from(reservation_id.len()).ok()?;
    let size = 53_usize
        .checked_add(part.len())?
        .checked_add(id.len())?
        .checked_add(expected_state.len())?
        .checked_add(worker.len())?
        .checked_add(token.len())?
        .checked_add(scope.len())?
        .checked_add(reservation_id.len())?;
    let tag = if reclaim {
        RECLAIM_CREDITED
    } else {
        CLAIM_CREDITED
    };
    write_head(out, (framed, size), (tag, now), (part, id))?;
    write_len_bytes(out, state_len, expected_state);
    write_len_bytes(out, worker_len, worker);
    write_len_bytes(out, token_len, token);
    out.extend_from_slice(&lease_ms.to_be_bytes());
    write_len_bytes(out, scope_len, scope);
    out.extend_from_slice(&shard_id.to_be_bytes());
    write_len_bytes(out, res_len, reservation_id);
    Some(())
}

/// Encodes a fast-path credited `Claim`/`Reclaim` log record into an exact-size buffer.
pub(crate) fn encode_claim_credited_raw(
    now: u64,
    partition: &Partition,
    id: &[u8],
    fields: (&[u8], &[u8], &[u8]),
    (lease_ms, reclaim): (u64, bool),
    credit: (&[u8], u64, &[u8]),
) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    write_claim_credited_raw(
        (&mut out, false),
        (now, partition, id),
        fields,
        (lease_ms, reclaim),
        credit,
    )?;
    Some(out)
}
