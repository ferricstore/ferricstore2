//! FSNP v1 workflow reply bodies (ADR-011): a `u16` status followed by a
//! typed value or a compact payload. Every shape here is byte-identical to
//! the Elixir server for the replies captured in this crate's fixtures.

mod claim_maps;
mod complete_claim;
mod encode;
mod handshake;
mod pipeline;
mod push;
mod query_compact;
mod record_compact;
#[cfg(test)]
mod tests;
mod topology;

use std::fmt;

use wf_application::commands::flow::Term;
use wf_application::commands::queue::{
    CompleteAndClaimOutcome, ItemOutcome as QueueOutcome, PackedClaimedFlows, ServiceError,
};

use crate::codec::{TooLong, Value};
use crate::request::ClaimShape;

pub use handshake::{COMPACT_CODECS, Handshake, handshake};
pub(crate) use pipeline::{
    PipelineMeta, PipelineValue, pipeline_encoded_cap, pipeline_outcomes_into,
};
pub use topology::{Topology, shards};

/// Success status.
pub const STATUS_OK: u16 = 0;
/// Command error status; the payload is the error map.
pub const STATUS_ERROR: u16 = 1;
/// Overload status: nothing ran and the client may retry after
/// `retry_after_ms` (ADR-017).
pub const STATUS_BUSY: u16 = 4;

/// Authentication required or refused (ADR-030).
pub const STATUS_AUTH: u16 = 2;

/// The user may not run the command (ADR-030).
pub const STATUS_NOPERM: u16 = 3;
/// Not led here: nothing ran; the client refreshes `SHARDS` and retries
/// (ADR-018).
pub const STATUS_REROUTE: u16 = 5;
/// Malformed request status.
pub const STATUS_BAD_REQUEST: u16 = 6;

/// How long a busy refusal asks clients to wait, as Elixir does.
const BUSY_RETRY_AFTER_MS: i64 = 100;

const COMPACT_CLAIM_JOBS: u8 = 0x80;
const COMPACT_OK_LIST: u8 = 0x81;
const COMPACT_COMPLETE_AND_CLAIM: u8 = 0x8A;
const COMPACT_PUSH_BATCH: u8 = 0x8B;
const EMPTY_ATTRIBUTES: [u8; 5] = [6, 0, 0, 0, 0];

/// A reply part longer than the protocol's `u32` length field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplyTooLong;

impl fmt::Display for ReplyTooLong {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("reply part exceeds the u32 length limit")
    }
}

impl std::error::Error for ReplyTooLong {}

impl From<TooLong> for ReplyTooLong {
    fn from(_: TooLong) -> Self {
        Self
    }
}

fn typed(status: u16, value: &Value) -> Result<Vec<u8>, ReplyTooLong> {
    let mut body = status.to_be_bytes().to_vec();
    value.encode(&mut body)?;
    Ok(body)
}

fn text(bytes: &[u8]) -> Value {
    Value::Bin(bytes.to_vec())
}

/// The `GOAWAY` event a stopping server pushes (ADR-033), as Elixir's
/// `notify_native_goaway` sends it: why, the milliseconds its clients have
/// to go, and that they should connect again.
///
/// # Errors
/// Never in practice: every part is short.
pub fn goaway(grace_ms: u64) -> Result<Vec<u8>, ReplyTooLong> {
    typed(
        STATUS_OK,
        &Value::Map(vec![
            (b"reason".to_vec(), text(b"server_shutdown")),
            (b"grace_ms".to_vec(), handshake::int(grace_ms)),
            (b"reconnect".to_vec(), Value::Bool(true)),
        ]),
    )
}

/// A success reply carrying an application [`Term`] (ADR-014).
///
/// # Errors
/// Refuses a part longer than `u32::MAX` bytes.
pub fn term(term: &Term) -> Result<Vec<u8>, ReplyTooLong> {
    let mut body = Vec::new();
    encode::encode_term(term, &mut body)?;
    Ok(body)
}

/// Appends a success reply carrying `term` directly into `out`.
pub(crate) fn term_into(term: &Term, out: &mut Vec<u8>) -> Result<(), ReplyTooLong> {
    encode::encode_term(term, out)
}

/// The reply to a failed service call: a query failure's diagnostic map,
/// a malformed request's `bad_request` map with status 6 (ADR-014 step 12),
/// an overload's retryable `busy` map with status 4 (ADR-017) and a
/// non-leader's `reroute` map with status 5 (ADR-018); any other error is
/// the `ERR ...` map with status 1.
///
/// # Errors
/// Refuses a part longer than `u32::MAX` bytes.
pub fn service_error(failure: &ServiceError) -> Result<Vec<u8>, ReplyTooLong> {
    let mut body = Vec::new();
    encode::encode_service_error(failure, &mut body)?;
    Ok(body)
}

/// Appends a failed service call reply directly into `out`.
pub(crate) fn service_error_into(
    failure: &ServiceError,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    encode::encode_service_error(failure, out)
}

/// A success reply carrying `text`, such as `OK`.
///
/// # Errors
/// Refuses text longer than `u32::MAX` bytes.
pub fn ok_text(bytes: &[u8]) -> Result<Vec<u8>, ReplyTooLong> {
    let mut body = Vec::new();
    encode::encode_ok_text(bytes, &mut body)?;
    Ok(body)
}

/// Appends a success reply carrying `bytes` directly into `out`.
pub(crate) fn ok_text_into(bytes: &[u8], out: &mut Vec<u8>) -> Result<(), ReplyTooLong> {
    encode::encode_ok_text(bytes, out)
}

/// An error reply: `status` and the Elixir error map `{code, message,
/// retry_after_ms, retryable, safe_to_retry}` for a non-retryable error.
///
/// # Errors
/// Refuses a message longer than `u32::MAX` bytes.
pub fn error(status: u16, message: &str) -> Result<Vec<u8>, ReplyTooLong> {
    refusal(status, "error", message)
}

/// A non-retryable refusal reply with its own `code`, as Elixir's
/// `deadline_exceeded` and `invalid_deadline`.
///
/// # Errors
/// Refuses a message longer than `u32::MAX` bytes.
pub fn refusal(status: u16, code: &str, message: &str) -> Result<Vec<u8>, ReplyTooLong> {
    let mut body = Vec::new();
    encode::encode_refusal(status, code, message, 0, false, &mut body)?;
    Ok(body)
}

/// Appends a non-retryable refusal reply directly into `out`.
pub(crate) fn refusal_into(
    status: u16,
    code: &str,
    message: &str,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    encode::encode_refusal(status, code, message, 0, false, out)
}

/// The typed all-succeeded reply for `count` batch items: a list of `OK`.
///
/// # Errors
/// Refuses a count above `u32::MAX`.
pub fn ok_text_list(count: usize) -> Result<Vec<u8>, ReplyTooLong> {
    let mut body = Vec::new();
    encode::encode_ok_text_list(count, &mut body)?;
    Ok(body)
}

/// Appends a typed all-succeeded reply directly into `out`.
pub(crate) fn ok_text_list_into(count: usize, out: &mut Vec<u8>) -> Result<(), ReplyTooLong> {
    encode::encode_ok_text_list(count, out)
}

/// The compact all-succeeded reply for `count` batch items.
///
/// # Errors
/// Refuses a count above `u32::MAX`.
pub fn compact_ok_list(count: usize) -> Result<Vec<u8>, ReplyTooLong> {
    let mut body = Vec::new();
    encode::encode_compact_ok_list(count, &mut body)?;
    Ok(body)
}

/// Appends a compact all-succeeded reply directly into `out`.
pub(crate) fn compact_ok_list_into(count: usize, out: &mut Vec<u8>) -> Result<(), ReplyTooLong> {
    encode::encode_compact_ok_list(count, out)
}

/// The outcome of one batch item.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ItemOutcome<'a> {
    /// The item succeeded.
    Ok,
    /// The item failed with this `ERR ...` message.
    Error(&'a str),
}

/// The per-item batch reply: `ok`, or `[error, message]`, per item in order.
///
/// # Errors
/// Refuses more than `u32::MAX` items or an over-long message.
pub fn item_outcomes(outcomes: &[ItemOutcome<'_>]) -> Result<Vec<u8>, ReplyTooLong> {
    let mut body = Vec::new();
    encode::encode_item_outcomes(outcomes, &mut body)?;
    Ok(body)
}

/// Appends per-item queue batch outcomes directly into `out`.
pub(crate) fn queue_outcomes_into(
    outcomes: &[QueueOutcome],
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    encode::encode_queue_outcomes(outcomes, out)
}

/// One claimed Flow in a claim reply.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClaimedJob<'a> {
    /// Flow id.
    pub id: &'a [u8],
    /// Partition name.
    pub partition: &'a [u8],
    /// Lease token.
    pub lease_token: &'a [u8],
    /// Fencing token.
    pub fencing_token: i64,
    /// Run state, sent for the state shapes.
    pub run_state: &'a [u8],
    /// The attributes as an encoded map, sent for the attribute shapes. Empty
    /// for none, which is sent as a map with no entries.
    pub attributes: &'a [u8],
}

/// The compact claim reply (tag `0x80`).
///
/// # Errors
/// Refuses more than `u32::MAX` jobs or an over-long field.
pub fn compact_claim_jobs(
    jobs: &[ClaimedJob<'_>],
    shape: ClaimShape,
) -> Result<Vec<u8>, ReplyTooLong> {
    let mut body = Vec::new();
    encode::encode_compact_claim_jobs(jobs, shape, &mut body)?;
    Ok(body)
}

/// Appends a compact claim reply directly from [`PackedClaimedFlows`] into `out`.
pub(crate) fn compact_claim_packed_into(
    flows: &PackedClaimedFlows,
    shape: ClaimShape,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    encode::encode_compact_claim_packed(flows, shape, out)
}

/// The typed claim reply for connections that did not negotiate the compact
/// form: an array of rows in the same field order as the compact reply.
///
/// # Errors
/// Refuses more than `u32::MAX` jobs or an over-long field.
pub fn typed_claim_jobs(
    jobs: &[ClaimedJob<'_>],
    shape: ClaimShape,
) -> Result<Vec<u8>, ReplyTooLong> {
    let mut body = Vec::new();
    encode::encode_typed_claim_jobs(jobs, shape, &mut body)?;
    Ok(body)
}

/// Appends a typed claim reply directly from [`PackedClaimedFlows`] into `out`.
pub(crate) fn typed_claim_packed_into(
    flows: &PackedClaimedFlows,
    shape: ClaimShape,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    encode::encode_typed_claim_packed(flows, shape, out)
}

/// Appends a typed `return: "jobs"` claim reply directly from
/// [`PackedClaimedFlows`] into `out`.
pub(crate) fn typed_claim_job_maps_into(
    flow_type: &[u8],
    flows: &PackedClaimedFlows,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    claim_maps::encode_typed_claim_job_maps(flow_type, flows, out)
}

/// Appends a compact `FLOW.COMPLETE_AND_CLAIM` reply (tag `0x8A`) into `out`.
pub(crate) fn compact_complete_and_claim_into(
    outcome: &CompleteAndClaimOutcome,
    shape: ClaimShape,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    complete_claim::encode_compact_complete_and_claim(outcome, shape, out)
}

/// Appends a compact `FLOW.PUSH.BATCH` jobs payload (tag `0x8B`) into `out`.
pub(crate) fn compact_push_batch_into(
    subscription_id: u64,
    flows: &PackedClaimedFlows,
    shape: ClaimShape,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    push::encode_push_batch(subscription_id, flows, shape, out)
}

/// Appends a compact `FLOW.PUSH.BATCH` termination payload (tag `0x8B`) into `out`.
pub(crate) fn compact_push_terminated_into(
    subscription_id: u64,
    error: &ServiceError,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    push::encode_push_terminated(subscription_id, error, out)
}

/// Attempts to encode a `FLOW.QUERY` reply using `flow_query_result_v1`
/// (`0xA0`); returns `Ok(false)` when typed `Term` encoding should be used.
pub(crate) fn compact_query_result_into(
    term: &Term,
    out: &mut Vec<u8>,
) -> Result<bool, ReplyTooLong> {
    query_compact::encode_compact_query_result(term, out)
}

/// Attempts to encode a `FLOW.GET` reply using `flow_record_v1` (`0x84`);
/// returns `Ok(false)` when `term` is `Term::Nil` or non-map.
#[cfg(test)]
pub(crate) fn compact_flow_record_into(
    term: &Term,
    out: &mut Vec<u8>,
) -> Result<bool, ReplyTooLong> {
    record_compact::encode_compact_flow_record(term, out)
}

/// Transcodes a pre-encoded typed-map `FLOW.GET` reply directly into
/// `flow_record_v1` (`0x84`) without constructing an intermediate `Term`.
pub(crate) fn compact_flow_record_from_typed_into(
    typed: &[u8],
    out: &mut Vec<u8>,
) -> Result<bool, ReplyTooLong> {
    record_compact::encode_compact_flow_record_from_typed(typed, out)
}
