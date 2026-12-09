//! An append larger than a peer frame (ADR-018): its entries go as
//! several appends, each at most the frame limit and each following the
//! one before.

use std::io;

use openraft::raft::AppendEntriesRequest;
use openraft::type_config::alias::LogIdOf;

use super::super::{Config, codec};
use super::{Recipient, invalid, put_bytes, put_log_id, put_u64, put_vote};

/// Bytes an entry takes in a request besides its own: its log id (a tag,
/// then term, node and index) and its length.
const ENTRY_HEAD: usize = 1 + 24 + 4;
/// Fixed bytes of an append request header excluding optional log id bodies:
/// group (8), member (8), kind (1), vote (17), prev tag (1), commit tag (1),
/// and entry count (4).
const BASE_HEAD: usize = 8 + 8 + 1 + 17 + 1 + 1 + 4;
/// Body bytes of a present log id (term, node, index).
const LOG_ID_BODY: usize = 24;

/// An append for `recipient` as requests of at most `limit` bytes each:
/// its entries in order, each request's previous log id the last entry of
/// the one before; one without entries is one request. Each request is
/// sized first and each entry's bytes, shared with the log, are copied
/// into it once.
///
/// # Errors
/// An entry too large for the format or, with the request around it, for
/// `limit`.
pub(crate) fn encode_append(
    recipient: Recipient,
    append: &AppendEntriesRequest<Config>,
    limit: usize,
) -> io::Result<Vec<Vec<u8>>> {
    let head = |prev: Option<&LogIdOf<Config>>, capacity: usize| {
        let mut out = Vec::with_capacity(capacity);
        put_u64(&mut out, recipient.group);
        put_u64(&mut out, recipient.member);
        out.push(1);
        put_vote(&mut out, &append.vote);
        put_log_id(&mut out, prev);
        put_log_id(&mut out, append.leader_commit.as_ref());
        out
    };
    let commit_extra = if append.leader_commit.is_some() {
        LOG_ID_BODY
    } else {
        0
    };
    // Heartbeat fast path: no entries to encode or partition.
    if append.entries.is_empty() {
        let prev_extra = if append.prev_log_id.is_some() {
            LOG_ID_BODY
        } else {
            0
        };
        let capacity = BASE_HEAD
            .saturating_add(prev_extra)
            .saturating_add(commit_extra);
        let mut request = head(append.prev_log_id.as_ref(), capacity);
        request.extend_from_slice(&0_u32.to_be_bytes());
        return Ok(vec![request]);
    }
    // Upper bound on the header size when `prev_log_id` is present.
    let fixed = BASE_HEAD
        .saturating_add(LOG_ID_BODY)
        .saturating_add(commit_extra);
    let encoded = append
        .entries
        .iter()
        .map(codec::encode)
        .collect::<io::Result<Vec<_>>>()?;
    // Where each request's entries end, and their bytes.
    let mut parts: Vec<(usize, usize)> = Vec::new();
    let mut taken = 0_usize;
    for (at, bytes) in encoded.iter().enumerate() {
        let one = ENTRY_HEAD.saturating_add(bytes.len());
        if fixed.saturating_add(one) > limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a log entry does not fit the peer frame limit",
            ));
        }
        // An empty part takes the entry: it fits alone, as checked above.
        if taken > 0 && fixed.saturating_add(taken).saturating_add(one) > limit {
            parts.push((at, taken));
            taken = 0;
        }
        taken = taken.saturating_add(one);
    }
    parts.push((encoded.len(), taken));
    let mut requests = Vec::with_capacity(parts.len());
    let mut prev = append.prev_log_id;
    let mut first = 0;
    for (end, taken) in parts {
        let entries = append.entries.get(first..end).unwrap_or_default();
        let count = u32::try_from(entries.len()).map_err(|_| invalid())?;
        let mut request = head(prev.as_ref(), fixed.saturating_add(taken));
        request.extend_from_slice(&count.to_be_bytes());
        for (entry, bytes) in entries
            .iter()
            .zip(encoded.get(first..end).unwrap_or_default())
        {
            put_log_id(&mut request, Some(&entry.log_id));
            put_bytes(&mut request, bytes)?;
            prev = Some(entry.log_id);
        }
        requests.push(request);
        first = end;
    }
    Ok(requests)
}
