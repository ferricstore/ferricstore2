//! An append read out of the frame it came in, without copying its entries.

use std::io;
use std::sync::Arc;

use openraft::raft::AppendEntriesRequest;
use wf_ports::consensus::log::EntryBytes;

use super::super::codec;
use super::reader::Reader;
use super::{Recipient, Request, decode_request, invalid};

/// Whether `body` is a non-empty `AppendEntries` frame (> max 88-byte heartbeat).
pub(crate) fn is_nonempty_append(body: &[u8]) -> bool {
    body.len() > 88 && body.get(16) == Some(&1)
}

/// Decodes a request backed by a single owned `Arc<Vec<u8>>` frame, slicing
/// every `AppendEntries` payload directly out of `frame` with zero copies.
///
/// # Errors
/// Bytes no member wrote.
pub(crate) fn decode_request_owned(frame: &Arc<Vec<u8>>) -> io::Result<(Recipient, Request)> {
    let total_len = frame.len();
    let mut reader = Reader(frame);
    let recipient = Recipient {
        group: reader.u64()?,
        member: reader.u64()?,
    };
    if reader.u8()? != 1 {
        return decode_request(frame);
    }
    let vote = reader.vote()?;
    let prev_log_id = reader.log_id()?;
    let leader_commit = reader.log_id()?;
    let count = usize::try_from(reader.u32()?).map_err(|_| invalid())?;
    let max_entries = reader.0.len().checked_div(29).unwrap_or(0);
    let mut entries = Vec::with_capacity(count.min(max_entries));
    for _ in 0..count {
        let id = reader.entry_id()?.ok_or_else(invalid)?;
        let (start, len) = reader.bytes_span(total_len)?;
        let entry = EntryBytes::sliced(Arc::clone(frame), start, len);
        entries.push(codec::decode(id, entry)?);
    }
    let request = Request::Append(AppendEntriesRequest {
        vote,
        prev_log_id,
        entries,
        leader_commit,
    });
    reader.done((recipient, request))
}
