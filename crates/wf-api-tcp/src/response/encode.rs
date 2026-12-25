//! Direct wire encoders for FSNP v1 reply bodies (no intermediate `Value` tree).

use wf_application::commands::flow::Term;
use wf_application::commands::queue::{
    ItemOutcome as QueueOutcome, PackedClaimedFlows, PackedClaimedItem, ServiceError,
};

use crate::codec::{put_bin, put_len};
use crate::request::ClaimShape;

use super::{
    BUSY_RETRY_AFTER_MS, COMPACT_CLAIM_JOBS, COMPACT_OK_LIST, ClaimedJob, EMPTY_ATTRIBUTES,
    ItemOutcome, ReplyTooLong, STATUS_AUTH, STATUS_BAD_REQUEST, STATUS_BUSY, STATUS_ERROR,
    STATUS_NOPERM, STATUS_OK, STATUS_REROUTE,
};

const OK_TEXT_ITEM: [u8; 7] = [4, 0, 0, 0, 2, b'O', b'K'];
const LOWER_OK_ITEM: [u8; 7] = [4, 0, 0, 0, 2, b'o', b'k'];
const ERROR_PAIR_PREFIX: [u8; 16] = [
    5, 0, 0, 0, 2, 4, 0, 0, 0, 5, b'e', b'r', b'r', b'o', b'r', 4,
];

fn put_map_bin(key: &[u8], value: &[u8], out: &mut Vec<u8>) -> Result<(), ReplyTooLong> {
    put_bin(key, out)?;
    out.push(4);
    put_bin(value, out)?;
    Ok(())
}

fn put_map_int(key: &[u8], value: i64, out: &mut Vec<u8>) -> Result<(), ReplyTooLong> {
    put_bin(key, out)?;
    out.push(3);
    out.extend_from_slice(&value.to_be_bytes());
    Ok(())
}

fn put_map_bool(key: &[u8], value: bool, out: &mut Vec<u8>) -> Result<(), ReplyTooLong> {
    put_bin(key, out)?;
    out.push(if value { 1 } else { 2 });
    Ok(())
}

pub(super) fn encode_term(term: &Term, out: &mut Vec<u8>) -> Result<(), ReplyTooLong> {
    out.extend_from_slice(&STATUS_OK.to_be_bytes());
    term.encode(out).ok_or(ReplyTooLong)
}

pub(super) fn encode_ok_text(bytes: &[u8], out: &mut Vec<u8>) -> Result<(), ReplyTooLong> {
    out.reserve(bytes.len().saturating_add(7));
    out.extend_from_slice(&STATUS_OK.to_be_bytes());
    out.push(4);
    put_bin(bytes, out)?;
    Ok(())
}

pub(super) fn encode_ok_text_list(count: usize, out: &mut Vec<u8>) -> Result<(), ReplyTooLong> {
    out.reserve(count.saturating_mul(OK_TEXT_ITEM.len()).saturating_add(7));
    out.extend_from_slice(&STATUS_OK.to_be_bytes());
    out.push(5);
    put_len(count, out)?;
    for _ in 0..count {
        out.extend_from_slice(&OK_TEXT_ITEM);
    }
    Ok(())
}

pub(super) fn encode_compact_ok_list(count: usize, out: &mut Vec<u8>) -> Result<(), ReplyTooLong> {
    out.reserve(7);
    out.extend_from_slice(&STATUS_OK.to_be_bytes());
    out.push(COMPACT_OK_LIST);
    put_len(count, out)?;
    Ok(())
}

pub(super) fn encode_item_outcomes(
    outcomes: &[ItemOutcome<'_>],
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    out.reserve(outcomes.len().saturating_mul(16).saturating_add(7));
    out.extend_from_slice(&STATUS_OK.to_be_bytes());
    out.push(5);
    put_len(outcomes.len(), out)?;
    for outcome in outcomes {
        match outcome {
            ItemOutcome::Ok => out.extend_from_slice(&LOWER_OK_ITEM),
            ItemOutcome::Error(message) => {
                out.extend_from_slice(&ERROR_PAIR_PREFIX);
                put_bin(message.as_bytes(), out)?;
            }
        }
    }
    Ok(())
}

pub(super) fn encode_queue_outcomes(
    outcomes: &[QueueOutcome],
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    out.reserve(outcomes.len().saturating_mul(16).saturating_add(7));
    out.extend_from_slice(&STATUS_OK.to_be_bytes());
    out.push(5);
    put_len(outcomes.len(), out)?;
    for outcome in outcomes {
        match outcome {
            Ok(()) => out.extend_from_slice(&LOWER_OK_ITEM),
            Err(error) => {
                let message = error.to_string();
                out.extend_from_slice(&ERROR_PAIR_PREFIX);
                put_bin(message.as_bytes(), out)?;
            }
        }
    }
    Ok(())
}

pub(super) fn encode_refusal(
    status: u16,
    code: &str,
    message: &str,
    retry_after_ms: i64,
    retryable: bool,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    out.reserve(code.len().saturating_add(message.len()).saturating_add(112));
    out.extend_from_slice(&status.to_be_bytes());
    out.push(6);
    put_len(5, out)?;
    put_map_bin(b"code", code.as_bytes(), out)?;
    put_map_bin(b"message", message.as_bytes(), out)?;
    put_map_int(b"retry_after_ms", retry_after_ms, out)?;
    put_map_bool(b"retryable", retryable, out)?;
    put_map_bool(b"safe_to_retry", retryable, out)?;
    Ok(())
}

pub(super) fn encode_service_error(
    failure: &ServiceError,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    match failure {
        ServiceError::Query(failure) => {
            out.extend_from_slice(&failure.status().to_be_bytes());
            failure.payload().encode(out).ok_or(ReplyTooLong)
        }
        ServiceError::Governance(denial) => {
            out.extend_from_slice(&STATUS_ERROR.to_be_bytes());
            denial.payload().encode(out).ok_or(ReplyTooLong)
        }
        ServiceError::NoAuth(message) => {
            encode_refusal(STATUS_AUTH, "error", message, 0, false, out)
        }
        ServiceError::NoPerm(message) => {
            encode_refusal(STATUS_NOPERM, "error", message, 0, false, out)
        }
        ServiceError::BadRequest(message) => {
            encode_refusal(STATUS_BAD_REQUEST, "bad_request", message, 0, false, out)
        }
        ServiceError::Busy => {
            let message = failure.to_string();
            encode_refusal(
                STATUS_BUSY,
                "busy",
                &message,
                BUSY_RETRY_AFTER_MS,
                true,
                out,
            )
        }
        ServiceError::Reroute => {
            let message = failure.to_string();
            out.reserve(message.len().saturating_add(144));
            out.extend_from_slice(&STATUS_REROUTE.to_be_bytes());
            out.push(6);
            put_len(6, out)?;
            put_map_bin(b"code", b"reroute", out)?;
            put_map_bin(b"message", message.as_bytes(), out)?;
            put_map_bin(b"reason", b"not_leader", out)?;
            put_map_int(b"retry_after_ms", 0, out)?;
            put_map_bool(b"retryable", true, out)?;
            put_map_bool(b"safe_to_retry", true, out)?;
            Ok(())
        }
        other => {
            let message = other.to_string();
            encode_refusal(STATUS_ERROR, "error", &message, 0, false, out)
        }
    }
}

/// A job's attributes as the map its row carries.
fn encoded_attributes(job: ClaimedJob<'_>) -> &[u8] {
    if job.attributes.is_empty() {
        &EMPTY_ATTRIBUTES
    } else {
        job.attributes
    }
}

pub(super) fn compact_claim_len(job: ClaimedJob<'_>, shape: ClaimShape) -> usize {
    let mut len = 20_usize
        .saturating_add(job.id.len())
        .saturating_add(job.partition.len())
        .saturating_add(job.lease_token.len());
    if matches!(
        shape,
        ClaimShape::JobsState | ClaimShape::JobsStateAttributes
    ) {
        len = len.saturating_add(4).saturating_add(job.run_state.len());
    }
    if shape.has_attributes() {
        len = len.saturating_add(encoded_attributes(job).len());
    }
    len
}

pub(super) fn write_compact_job(
    job: ClaimedJob<'_>,
    shape: ClaimShape,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    put_bin(job.id, out)?;
    put_bin(job.partition, out)?;
    put_bin(job.lease_token, out)?;
    out.extend_from_slice(&job.fencing_token.to_be_bytes());
    if matches!(
        shape,
        ClaimShape::JobsState | ClaimShape::JobsStateAttributes
    ) {
        put_bin(job.run_state, out)?;
    }
    if shape.has_attributes() {
        out.extend_from_slice(encoded_attributes(job));
    }
    Ok(())
}

pub(super) fn packed_as_job<'a>(
    flows: &'a PackedClaimedFlows,
    item: &PackedClaimedItem,
) -> ClaimedJob<'a> {
    ClaimedJob {
        id: flows.item_id(item),
        partition: flows.item_partition(item),
        lease_token: flows.item_lease_token(item),
        fencing_token: i64::try_from(item.fence).unwrap_or(i64::MAX),
        run_state: flows.item_run_state(item),
        attributes: flows.item_attributes(item),
    }
}

fn encode_compact_iter<'a, I>(
    jobs: I,
    shape: ClaimShape,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong>
where
    I: ExactSizeIterator<Item = ClaimedJob<'a>> + Clone,
{
    let total = jobs.clone().fold(7_usize, |acc, job| {
        acc.saturating_add(compact_claim_len(job, shape))
    });
    out.reserve(total);
    out.extend_from_slice(&STATUS_OK.to_be_bytes());
    out.push(COMPACT_CLAIM_JOBS);
    put_len(jobs.len(), out)?;
    for job in jobs {
        write_compact_job(job, shape, out)?;
    }
    Ok(())
}

pub(super) fn encode_compact_claim_jobs(
    jobs: &[ClaimedJob<'_>],
    shape: ClaimShape,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    encode_compact_iter(jobs.iter().copied(), shape, out)
}

pub(super) fn encode_compact_claim_packed(
    flows: &PackedClaimedFlows,
    shape: ClaimShape,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    encode_compact_iter(
        flows.items.iter().map(|item| packed_as_job(flows, item)),
        shape,
        out,
    )
}

fn write_typed_job(
    job: ClaimedJob<'_>,
    shape: ClaimShape,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    let fields = match shape {
        ClaimShape::Jobs => 4,
        ClaimShape::JobsState | ClaimShape::JobsAttributes => 5,
        ClaimShape::JobsStateAttributes => 6,
    };
    out.push(5);
    put_len(fields, out)?;
    out.push(4);
    put_bin(job.id, out)?;
    out.push(4);
    put_bin(job.partition, out)?;
    out.push(4);
    put_bin(job.lease_token, out)?;
    out.push(3);
    out.extend_from_slice(&job.fencing_token.to_be_bytes());
    if matches!(
        shape,
        ClaimShape::JobsState | ClaimShape::JobsStateAttributes
    ) {
        out.push(4);
        put_bin(job.run_state, out)?;
    }
    if shape.has_attributes() {
        out.extend_from_slice(encoded_attributes(job));
    }
    Ok(())
}

fn encode_typed_iter<'a, I>(
    jobs: I,
    shape: ClaimShape,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong>
where
    I: ExactSizeIterator<Item = ClaimedJob<'a>> + Clone,
{
    let total = jobs.clone().fold(7_usize, |acc, job| {
        acc.saturating_add(compact_claim_len(job, shape))
            .saturating_add(10)
    });
    out.reserve(total);
    out.extend_from_slice(&STATUS_OK.to_be_bytes());
    out.push(5);
    put_len(jobs.len(), out)?;
    for job in jobs {
        write_typed_job(job, shape, out)?;
    }
    Ok(())
}

pub(super) fn encode_typed_claim_jobs(
    jobs: &[ClaimedJob<'_>],
    shape: ClaimShape,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    encode_typed_iter(jobs.iter().copied(), shape, out)
}

pub(super) fn encode_typed_claim_packed(
    flows: &PackedClaimedFlows,
    shape: ClaimShape,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    encode_typed_iter(
        flows.items.iter().map(|item| packed_as_job(flows, item)),
        shape,
        out,
    )
}
