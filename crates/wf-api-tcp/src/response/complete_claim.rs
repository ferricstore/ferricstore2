//! Compact wire encoder for `FLOW.COMPLETE_AND_CLAIM` replies (tag `0x8A`,
//! ADR-036).

use wf_application::commands::queue::{
    BatchOutcomes, CompleteAndClaimOutcome, ServiceError,
};

use crate::codec::{put_bin, put_len};
use crate::request::ClaimShape;

use super::encode::{compact_claim_len, packed_as_job, write_compact_job};
use super::{
    COMPACT_COMPLETE_AND_CLAIM, ReplyTooLong, STATUS_AUTH, STATUS_BAD_REQUEST, STATUS_BUSY,
    STATUS_ERROR, STATUS_NOPERM, STATUS_OK, STATUS_REROUTE,
};

const COMPLETE_ALL_OK: u8 = 0x00;
const COMPLETE_ITEMS: u8 = 0x01;
const COMPLETE_ERROR: u8 = 0x02;
const ITEM_OK: u8 = 0x00;
const ITEM_ERROR: u8 = 0x01;
const CLAIM_OK: u8 = 0x00;
const CLAIM_ERROR: u8 = 0x01;

fn error_status(error: &ServiceError) -> u16 {
    match error {
        ServiceError::Query(failure) => failure.status(),
        ServiceError::NoAuth(_) => STATUS_AUTH,
        ServiceError::NoPerm(_) => STATUS_NOPERM,
        ServiceError::BadRequest(_) => STATUS_BAD_REQUEST,
        ServiceError::Busy => STATUS_BUSY,
        ServiceError::Reroute => STATUS_REROUTE,
        _ => STATUS_ERROR,
    }
}

/// Appends a compact `FLOW.COMPLETE_AND_CLAIM` reply (`STATUS_OK`, tag `0x8A`)
/// directly into `out`.
pub(super) fn encode_compact_complete_and_claim(
    outcome: &CompleteAndClaimOutcome,
    shape: ClaimShape,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    let claim_estimate = match &outcome.claimed {
        Ok(flows) => flows
            .items
            .iter()
            .fold(5_usize, |acc, item| {
                acc.saturating_add(compact_claim_len(packed_as_job(flows, item), shape))
            }),
        Err(_) => 64,
    };
    let complete_estimate = match &outcome.completed {
        Ok(BatchOutcomes::AllOk(_)) => 5,
        Ok(BatchOutcomes::Items(items)) => items.len().saturating_mul(8).saturating_add(5),
        Err(_) => 64,
    };
    out.reserve(
        3_usize
            .saturating_add(complete_estimate)
            .saturating_add(claim_estimate),
    );
    out.extend_from_slice(&STATUS_OK.to_be_bytes());
    out.push(COMPACT_COMPLETE_AND_CLAIM);

    match &outcome.completed {
        Ok(BatchOutcomes::AllOk(count)) => {
            out.push(COMPLETE_ALL_OK);
            put_len(*count, out)?;
        }
        Ok(BatchOutcomes::Items(items)) => {
            out.push(COMPLETE_ITEMS);
            put_len(items.len(), out)?;
            for item in items {
                match item {
                    Ok(()) => out.push(ITEM_OK),
                    Err(error) => {
                        out.push(ITEM_ERROR);
                        let message = error.to_string();
                        put_bin(message.as_bytes(), out)?;
                    }
                }
            }
        }
        Err(error) => {
            out.push(COMPLETE_ERROR);
            out.extend_from_slice(&error_status(error).to_be_bytes());
            let message = error.to_string();
            put_bin(message.as_bytes(), out)?;
        }
    }

    match &outcome.claimed {
        Ok(flows) => {
            out.push(CLAIM_OK);
            put_len(flows.items.len(), out)?;
            for item in &flows.items {
                write_compact_job(packed_as_job(flows, item), shape, out)?;
            }
        }
        Err(error) => {
            out.push(CLAIM_ERROR);
            out.extend_from_slice(&error_status(error).to_be_bytes());
            let message = error.to_string();
            put_bin(message.as_bytes(), out)?;
        }
    }
    Ok(())
}
