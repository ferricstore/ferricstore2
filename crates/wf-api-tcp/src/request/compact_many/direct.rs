//! Direct zero-`Term` decoder for compact independent mutation batches
//! (`0x92/0x93` `FAIL_MANY`, `0x97/0x98` `RETRY_MANY`, `0x99/0x9A`
//! `CANCEL_MANY`, `0x9B/0x9C` `TRANSITION_MANY`).

use std::sync::Arc;

use wf_application::commands::queue::{
    ByteSpan, PackedMutationBatch, PackedMutationItem, PackedMutationKind,
};

use crate::codec::Reader;

use super::super::RequestError;
use super::{Lease, MIN_ITEM_BYTES, layout};

/// Maximum items in one Flow mutation batch (matches `many::parse`).
const MAX_BATCH_ITEMS: usize = 100_000;

/// A compact independent mutation batch decoded straight into a single slab.
pub(crate) struct DirectCompactMany {
    pub(crate) ok_on_success: bool,
    pub(crate) batch: PackedMutationBatch,
}

fn kind_of(name: &str) -> Option<PackedMutationKind> {
    Some(match name {
        "FLOW.TRANSITION_MANY" => PackedMutationKind::Transition,
        "FLOW.RETRY_MANY" => PackedMutationKind::Retry,
        "FLOW.FAIL_MANY" => PackedMutationKind::Fail,
        "FLOW.CANCEL_MANY" => PackedMutationKind::Cancel,
        _ => return None,
    })
}

fn read_items(
    reader: &mut Reader<'_>,
    lease: Lease,
    count: usize,
    fallback: &mut bool,
    invalid: &impl Fn() -> RequestError,
) -> Result<Vec<PackedMutationItem>, RequestError> {
    let mut items = if *fallback {
        Vec::new()
    } else {
        Vec::with_capacity(count)
    };
    for _ in 0..count {
        let id = reader.span().ok_or_else(invalid)?;
        let item_partition = reader.optional_span().map_err(|_| invalid())?;
        let (lease_token, raw_fence) = match lease {
            Lease::Required => (
                Some(reader.span().ok_or_else(invalid)?),
                reader.i64().ok_or_else(invalid)?,
            ),
            Lease::Optional => {
                let fence = reader.i64().ok_or_else(invalid)?;
                (reader.optional_span().map_err(|_| invalid())?, fence)
            }
            Lease::None => (None, reader.i64().ok_or_else(invalid)?),
        };
        if id.is_empty()
            || item_partition.is_some_and(ByteSpan::is_empty)
            || lease_token.is_some_and(ByteSpan::is_empty)
        {
            *fallback = true;
        }
        let Ok(fence) = u64::try_from(raw_fence) else {
            *fallback = true;
            continue;
        };
        if !*fallback {
            items.push(PackedMutationItem {
                id,
                partition: item_partition,
                lease_token,
                fence,
            });
        }
    }
    Ok(items)
}

/// Decodes a compact `FLOW.{TRANSITION,RETRY,FAIL,CANCEL}_MANY` body directly
/// into a single-slab [`PackedMutationBatch`] without building `Term::Map`s.
///
/// Returns `Ok(None)` when the batch is atomic (`independent: false`), empty,
/// or carries edge-case fields that should fall back to `many_options` +
/// `flow::parse` for exact legacy error reporting and atomic rollback.
///
/// # Errors
/// Refuses a syntactically malformed compact frame (bad tag, truncated body,
/// unknown independence byte, or trailing bytes).
pub(crate) fn compact_many_direct(
    name: &str,
    body: &[u8],
    client_clock: bool,
) -> Result<Option<DirectCompactMany>, RequestError> {
    let Some(kind) = kind_of(name) else {
        return Ok(None);
    };
    let invalid = || RequestError::new(format!("ERR native compact {name} payload is invalid"));
    let mut reader = Reader::new(body);
    let tag = reader.u8().ok_or_else(invalid)?;
    let (ok_on_success, has_run_at, lease, has_states) = layout(name, tag).ok_or_else(invalid)?;
    let mut fallback = false;
    let (from_state, to_state) = if has_states {
        let from = reader.span().ok_or_else(invalid)?;
        let to = reader.span().ok_or_else(invalid)?;
        if from.is_empty()
            || to.is_empty()
            || to.slice(body) == b"running"
            || to.slice(body).len() > 64
        {
            fallback = true;
        }
        (Some(from), Some(to))
    } else {
        (None, None)
    };
    let partition = reader.optional_span().map_err(|_| invalid())?;
    if partition.is_some_and(ByteSpan::is_empty) {
        fallback = true;
    }
    let raw_now = reader.i64().ok_or_else(invalid)?;
    let now_ms = if client_clock {
        if matches!(kind, PackedMutationKind::Fail | PackedMutationKind::Cancel) {
            fallback = true;
            None
        } else if let Ok(ms) = u64::try_from(raw_now) {
            Some(ms)
        } else {
            fallback = true;
            None
        }
    } else {
        None
    };
    let run_at_ms = if has_run_at {
        if let Ok(ms) = u64::try_from(reader.i64().ok_or_else(invalid)?) {
            Some(ms)
        } else {
            fallback = true;
            None
        }
    } else {
        None
    };
    let independent = match reader.u8().ok_or_else(invalid)? {
        0 | 1 | 4 => false,
        2 | 3 => true,
        _ => return Err(invalid()),
    };
    if !independent {
        fallback = true;
    }
    let count = reader.count(MIN_ITEM_BYTES).ok_or_else(invalid)?;
    if count == 0 || count > MAX_BATCH_ITEMS {
        fallback = true;
    }
    let items = read_items(&mut reader, lease, count, &mut fallback, &invalid)?;
    if !reader.is_empty() {
        return Err(invalid());
    }
    if fallback {
        return Ok(None);
    }
    Ok(Some(DirectCompactMany {
        ok_on_success,
        batch: PackedMutationBatch {
            kind,
            data: Arc::from(body),
            from_state,
            to_state,
            partition,
            run_at_ms,
            now_ms,
            items,
        },
    }))
}
