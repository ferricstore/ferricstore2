//! An append larger than a peer frame (ADR-018): its entries go as
//! several appends, each at most the frame limit and each following the
//! one before.

use std::io;

use openraft::EntryPayload;
use openraft::raft::AppendEntriesRequest;
use openraft::type_config::alias::{EntryOf, LogIdOf};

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
/// Payload threshold above which single-frame `AppendEntries` may stream entry
/// payloads via vectored TCP writes instead of copying into `Link.write_buf`.
const VECTORED_THRESHOLD: usize = 4_096;
/// Maximum entry count that always fits a single vectored write regardless of
/// average entry size.
const VECTORED_MAX_SMALL_ENTRIES: usize = 32;
/// Minimum average encoded entry size (bytes) required before issuing multiple
/// vectored writes for batches with more than [`VECTORED_MAX_SMALL_ENTRIES`].
const VECTORED_MIN_AVG_BYTES: usize = 1_024;

/// Encoded form of an `AppendEntries` request ready for peer transmission.
pub(crate) enum AppendWire<'a> {
    /// Complete single frame already written into the caller's scratch buffer.
    Buffered,
    /// Single frame whose headers live in the caller's scratch buffer and whose
    /// entry payloads are borrowed directly via `(header_range, payload)` pairs.
    Vectored {
        total_len: usize,
        segments: Vec<((usize, usize), &'a [u8])>,
    },
    /// Multi-frame or membership-bearing append frames.
    Parts(Vec<Vec<u8>>),
}

/// Static payload for a blank entry (`codec::BLANK`).
const BLANK_PAYLOAD: [u8; 1] = [0];

/// An entry's wire payload without cloning `Proposal`'s `Arc`.
enum EntryBytes<'a> {
    Borrowed(&'a [u8]),
    Owned(Vec<u8>),
}

impl EntryBytes<'_> {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Borrowed(bytes) => bytes,
            Self::Owned(bytes) => bytes.as_slice(),
        }
    }
}

fn entry_bytes(entry: &EntryOf<Config>) -> io::Result<EntryBytes<'_>> {
    match &entry.payload {
        EntryPayload::Blank => Ok(EntryBytes::Borrowed(&BLANK_PAYLOAD)),
        EntryPayload::Normal(proposal) => Ok(EntryBytes::Borrowed(proposal.entry())),
        EntryPayload::Membership(membership) => {
            let mut out = vec![2];
            codec::put_membership(&mut out, membership)?;
            Ok(EntryBytes::Owned(out))
        }
    }
}

fn write_head(
    out: &mut Vec<u8>,
    recipient: Recipient,
    append: &AppendEntriesRequest<Config>,
    prev: Option<&LogIdOf<Config>>,
) {
    put_u64(out, recipient.group);
    put_u64(out, recipient.member);
    out.push(1);
    put_vote(out, &append.vote);
    put_log_id(out, prev);
    put_log_id(out, append.leader_commit.as_ref());
}

fn encode_vectored<'a>(
    recipient: Recipient,
    append: &'a AppendEntriesRequest<Config>,
    (prev_extra, commit_extra, total_len): (usize, usize, usize),
    count: u32,
    out: &mut Vec<u8>,
) -> io::Result<AppendWire<'a>> {
    let header_cap = BASE_HEAD
        .saturating_add(prev_extra)
        .saturating_add(commit_extra)
        .saturating_add(append.entries.len().saturating_mul(ENTRY_HEAD));
    out.clear();
    out.reserve(header_cap);
    write_head(out, recipient, append, append.prev_log_id.as_ref());
    out.extend_from_slice(&count.to_be_bytes());
    let mut segments = Vec::with_capacity(append.entries.len());
    let mut hdr_start = 0_usize;
    for entry in &append.entries {
        put_log_id(out, Some(&entry.log_id));
        let bytes = match &entry.payload {
            EntryPayload::Blank => BLANK_PAYLOAD.as_slice(),
            EntryPayload::Normal(proposal) => proposal.entry().as_slice(),
            EntryPayload::Membership(_) => return Err(invalid()),
        };
        let len = u32::try_from(bytes.len()).map_err(|_| invalid())?;
        out.extend_from_slice(&len.to_be_bytes());
        let hdr_end = out.len();
        segments.push(((hdr_start, hdr_end), bytes));
        hdr_start = hdr_end;
    }
    Ok(AppendWire::Vectored {
        total_len,
        segments,
    })
}

fn encode_buffered(
    recipient: Recipient,
    append: &AppendEntriesRequest<Config>,
    total_len: usize,
    count: u32,
    out: &mut Vec<u8>,
) -> io::Result<AppendWire<'static>> {
    out.clear();
    out.reserve(total_len);
    write_head(out, recipient, append, append.prev_log_id.as_ref());
    out.extend_from_slice(&count.to_be_bytes());
    for entry in &append.entries {
        put_log_id(out, Some(&entry.log_id));
        let bytes = match &entry.payload {
            EntryPayload::Blank => BLANK_PAYLOAD.as_slice(),
            EntryPayload::Normal(proposal) => proposal.entry().as_slice(),
            EntryPayload::Membership(_) => return Err(invalid()),
        };
        put_bytes(out, bytes)?;
    }
    Ok(AppendWire::Buffered)
}

fn should_vectorize(total_entries_bytes: usize, entry_count: usize) -> bool {
    total_entries_bytes >= VECTORED_THRESHOLD
        && (entry_count <= VECTORED_MAX_SMALL_ENTRIES
            || total_entries_bytes
                .checked_div(entry_count)
                .is_some_and(|avg| avg >= VECTORED_MIN_AVG_BYTES))
}

/// Encodes `append` for peer transmission:
/// - heartbeats and small or high-fragmentation single frames write into `out`
///   (`AppendWire::Buffered`);
/// - larger single frames write only headers into `out` and borrow entry bytes
///   directly for vectored TCP I/O (`AppendWire::Vectored`, zero payload copy);
/// - oversized or membership-bearing appends split into `AppendWire::Parts`.
///
/// # Errors
/// An entry too large for the format or, with the request around it, for
/// `limit`.
pub(crate) fn encode_append_wire<'a>(
    recipient: Recipient,
    append: &'a AppendEntriesRequest<Config>,
    limit: usize,
    out: &mut Vec<u8>,
) -> io::Result<AppendWire<'a>> {
    let commit_extra = if append.leader_commit.is_some() {
        LOG_ID_BODY
    } else {
        0
    };
    let prev_extra = if append.prev_log_id.is_some() {
        LOG_ID_BODY
    } else {
        0
    };
    // Heartbeat fast path: no entries to encode or partition.
    if append.entries.is_empty() {
        let capacity = BASE_HEAD
            .saturating_add(prev_extra)
            .saturating_add(commit_extra);
        out.clear();
        out.reserve(capacity);
        write_head(out, recipient, append, append.prev_log_id.as_ref());
        out.extend_from_slice(&0_u32.to_be_bytes());
        return Ok(AppendWire::Buffered);
    }
    // Upper bound on header size when `prev_log_id` is present.
    let fixed = BASE_HEAD
        .saturating_add(LOG_ID_BODY)
        .saturating_add(commit_extra);
    let mut total_entries_bytes = 0_usize;
    let mut has_membership = false;
    let mut fits_one = true;
    for entry in &append.entries {
        let len = match &entry.payload {
            EntryPayload::Blank => BLANK_PAYLOAD.len(),
            EntryPayload::Normal(proposal) => proposal.entry().len(),
            EntryPayload::Membership(_) => {
                has_membership = true;
                fits_one = false;
                break;
            }
        };
        let one = ENTRY_HEAD.saturating_add(len);
        if fixed.saturating_add(one) > limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a log entry does not fit the peer frame limit",
            ));
        }
        total_entries_bytes = total_entries_bytes.saturating_add(one);
        if fixed.saturating_add(total_entries_bytes) > limit {
            fits_one = false;
            break;
        }
    }
    if fits_one && !has_membership {
        let count = u32::try_from(append.entries.len()).map_err(|_| invalid())?;
        let total_len = BASE_HEAD
            .saturating_add(prev_extra)
            .saturating_add(commit_extra)
            .saturating_add(total_entries_bytes);
        if should_vectorize(total_entries_bytes, append.entries.len()) {
            return encode_vectored(
                recipient,
                append,
                (prev_extra, commit_extra, total_len),
                count,
                out,
            );
        }
        return encode_buffered(recipient, append, total_len, count, out);
    }
    encode_append_parts(recipient, append, limit, fixed).map(AppendWire::Parts)
}

/// Multi-part or membership-bearing append encoding.
fn encode_append_parts(
    recipient: Recipient,
    append: &AppendEntriesRequest<Config>,
    limit: usize,
    fixed: usize,
) -> io::Result<Vec<Vec<u8>>> {
    let encoded = append
        .entries
        .iter()
        .map(entry_bytes)
        .collect::<io::Result<Vec<_>>>()?;
    let mut parts: Vec<(usize, usize)> = Vec::new();
    let mut taken = 0_usize;
    for (at, bytes) in encoded.iter().enumerate() {
        let one = ENTRY_HEAD.saturating_add(bytes.as_slice().len());
        if fixed.saturating_add(one) > limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a log entry does not fit the peer frame limit",
            ));
        }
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
        let mut request = Vec::with_capacity(fixed.saturating_add(taken));
        write_head(&mut request, recipient, append, prev.as_ref());
        request.extend_from_slice(&count.to_be_bytes());
        for (entry, bytes) in entries
            .iter()
            .zip(encoded.get(first..end).unwrap_or_default())
        {
            put_log_id(&mut request, Some(&entry.log_id));
            put_bytes(&mut request, bytes.as_slice())?;
            prev = Some(entry.log_id);
        }
        requests.push(request);
        first = end;
    }
    Ok(requests)
}

/// An append for `recipient` as requests of at most `limit` bytes each:
/// its entries in order, each request's previous log id the last entry of
/// the one before; one without entries is one request.
///
/// # Errors
/// An entry too large for the format or, with the request around it, for
/// `limit`.
#[cfg(test)]
pub(crate) fn encode_append(
    recipient: Recipient,
    append: &AppendEntriesRequest<Config>,
    limit: usize,
) -> io::Result<Vec<Vec<u8>>> {
    let mut single = Vec::new();
    match encode_append_wire(recipient, append, limit, &mut single)? {
        AppendWire::Buffered => Ok(vec![single]),
        AppendWire::Vectored {
            total_len,
            segments,
        } => {
            let mut flat = Vec::with_capacity(total_len);
            for ((start, end), payload) in segments {
                flat.extend_from_slice(single.get(start..end).unwrap_or_default());
                flat.extend_from_slice(payload);
            }
            Ok(vec![flat])
        }
        AppendWire::Parts(parts) => Ok(parts),
    }
}

#[cfg(test)]
mod tests {
    use super::should_vectorize;

    #[test]
    fn vectored_threshold_skips_many_small_entries_and_keeps_large_ones() {
        assert!(!should_vectorize(2_048, 4));
        assert!(should_vectorize(8_192, 8));
        assert!(should_vectorize(4_096, 32));
        // 64 tiny entries (128 bytes each = 8 KiB total): buffered avoids extra writev syscalls.
        assert!(!should_vectorize(8_192, 64));
        // 64 large entries (2 KiB each = 128 KiB total): vectored avoids payload copies.
        assert!(should_vectorize(131_072, 64));
    }
}
