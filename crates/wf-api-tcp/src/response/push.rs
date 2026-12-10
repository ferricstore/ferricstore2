//! Compact wire encoder for unsolicited `FLOW.PUSH.BATCH` (`0x0260`, tag
//! `0x8B`, ADR-037) server-to-client frames.

use wf_application::commands::queue::{PackedClaimedFlows, ServiceError};

use crate::codec::{put_bin, put_len};
use crate::request::ClaimShape;

use super::complete_claim::error_status;
use super::encode::{compact_claim_len, packed_as_job, write_compact_job};
use super::{COMPACT_PUSH_BATCH, ReplyTooLong, STATUS_OK};

const PUSH_KIND_JOBS: u8 = 0x00;
const PUSH_KIND_TERMINATED: u8 = 0x01;

/// Appends a compact `FLOW.PUSH.BATCH` jobs frame body (`STATUS_OK`, tag
/// `0x8B`, `kind = 0x00`) directly into `out`.
pub(super) fn encode_push_batch(
    subscription_id: u64,
    flows: &PackedClaimedFlows,
    shape: ClaimShape,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    let total = flows.items.iter().fold(16_usize, |acc, item| {
        acc.saturating_add(compact_claim_len(packed_as_job(flows, item), shape))
    });
    out.reserve(total);
    out.extend_from_slice(&STATUS_OK.to_be_bytes());
    out.push(COMPACT_PUSH_BATCH);
    out.extend_from_slice(&subscription_id.to_be_bytes());
    out.push(PUSH_KIND_JOBS);
    put_len(flows.items.len(), out)?;
    for item in &flows.items {
        write_compact_job(packed_as_job(flows, item), shape, out)?;
    }
    Ok(())
}

/// Appends a compact `FLOW.PUSH.BATCH` termination frame body (`STATUS_OK`,
/// tag `0x8B`, `kind = 0x01`) directly into `out`.
pub(super) fn encode_push_terminated(
    subscription_id: u64,
    error: &ServiceError,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    let message = error.to_string();
    out.reserve(18_usize.saturating_add(message.len()));
    out.extend_from_slice(&STATUS_OK.to_be_bytes());
    out.push(COMPACT_PUSH_BATCH);
    out.extend_from_slice(&subscription_id.to_be_bytes());
    out.push(PUSH_KIND_TERMINATED);
    out.extend_from_slice(&error_status(error).to_be_bytes());
    put_bin(message.as_bytes(), out)?;
    Ok(())
}
