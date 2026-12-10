//! Compact request parsers for credit-based push delivery (`0x025D`–`0x025F`,
//! ADR-037).

use crate::codec::Reader;
use crate::frame::FLAG_CUSTOM_PAYLOAD;

use super::compact::{CLAIM_DUE_TAG, parse_claim_due_body};
use super::{ClaimDue, RequestError};

const PUSH_SUBSCRIBE_TAG: u8 = 0xA1;
const PUSH_CREDIT_TAG: u8 = 0xA2;
const PUSH_UNSUBSCRIBE_TAG: u8 = 0xA3;

/// Parsed compact `FLOW.PUSH.SUBSCRIBE` body (tag `0xA1`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PushSubscribe {
    pub(crate) subscription_id: u64,
    pub(crate) initial_credits: u32,
    pub(crate) max_batch: u32,
    pub(crate) claim: ClaimDue,
}

/// Parsed compact `FLOW.PUSH.CREDIT` body (tag `0xA2`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PushCredit {
    pub(crate) subscription_id: u64,
    pub(crate) grant_credits: u32,
}

/// Parsed compact `FLOW.PUSH.UNSUBSCRIBE` body (tag `0xA3`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PushUnsubscribe {
    pub(crate) subscription_id: u64,
}

fn compact_reader<'a>(
    flags: u8,
    body: &'a [u8],
    expected_tag: u8,
    cmd: &str,
) -> Result<Reader<'a>, RequestError> {
    if flags & FLAG_CUSTOM_PAYLOAD == 0 {
        return Err(RequestError::new(format!(
            "ERR {cmd} requires the compact request payload"
        )));
    }
    let mut reader = Reader::new(body);
    if reader.u8() != Some(expected_tag) {
        return Err(RequestError::new(format!(
            "ERR native compact {cmd} payload is invalid"
        )));
    }
    Ok(reader)
}

/// Parses a compact `FLOW.PUSH.SUBSCRIBE` body:
/// `[0xA1][subscription_id: u64][initial_credits: u32][max_batch: u32][0x91][claim_due...]`.
pub(crate) fn push_subscribe(flags: u8, body: &[u8]) -> Result<PushSubscribe, RequestError> {
    let invalid = || RequestError::new("ERR native compact FLOW.PUSH.SUBSCRIBE payload is invalid");
    let mut reader = compact_reader(flags, body, PUSH_SUBSCRIBE_TAG, "FLOW.PUSH.SUBSCRIBE")?;
    let subscription_id = reader.u64().ok_or_else(invalid)?;
    let initial_credits = reader.u32().ok_or_else(invalid)?;
    let max_batch = reader.u32().ok_or_else(invalid)?;
    if reader.u8() != Some(CLAIM_DUE_TAG) {
        return Err(invalid());
    }
    let claim = parse_claim_due_body(&mut reader, &invalid)?;
    if !reader.is_empty() {
        return Err(invalid());
    }
    Ok(PushSubscribe {
        subscription_id,
        initial_credits,
        max_batch,
        claim,
    })
}

/// Parses a compact `FLOW.PUSH.CREDIT` body:
/// `[0xA2][subscription_id: u64][grant_credits: u32]`.
pub(crate) fn push_credit(flags: u8, body: &[u8]) -> Result<PushCredit, RequestError> {
    let invalid = || RequestError::new("ERR native compact FLOW.PUSH.CREDIT payload is invalid");
    let mut reader = compact_reader(flags, body, PUSH_CREDIT_TAG, "FLOW.PUSH.CREDIT")?;
    let subscription_id = reader.u64().ok_or_else(invalid)?;
    let grant_credits = reader.u32().ok_or_else(invalid)?;
    if !reader.is_empty() {
        return Err(invalid());
    }
    Ok(PushCredit {
        subscription_id,
        grant_credits,
    })
}

/// Parses a compact `FLOW.PUSH.UNSUBSCRIBE` body:
/// `[0xA3][subscription_id: u64]`.
pub(crate) fn push_unsubscribe(flags: u8, body: &[u8]) -> Result<PushUnsubscribe, RequestError> {
    let invalid =
        || RequestError::new("ERR native compact FLOW.PUSH.UNSUBSCRIBE payload is invalid");
    let mut reader = compact_reader(flags, body, PUSH_UNSUBSCRIBE_TAG, "FLOW.PUSH.UNSUBSCRIBE")?;
    let subscription_id = reader.u64().ok_or_else(invalid)?;
    if !reader.is_empty() {
        return Err(invalid());
    }
    Ok(PushUnsubscribe { subscription_id })
}
