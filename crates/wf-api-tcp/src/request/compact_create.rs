//! Compact `FLOW.CREATE_MANY` bodies, as Elixir's codec reads them.
//!
//! Tags: `0x90` (items `[id, payload]`, no partition), `0x96` (a batch
//! partition, `u32::MAX` length for none, then the same items) and `0x9E`
//! (items `[id, partition, payload]`). After the tag: the type, the state,
//! for `0x96` the partition, `now_ms`, `run_at_ms`, an independence byte
//! (`0` default, `1` false, `2` true), a return byte (`1` asks for a single
//! `OK` on success) and the item count, then the items.

use std::sync::Arc;

use wf_application::commands::flow::Term;
use wf_application::commands::flow::create::{
    MAX_PARTITION_KEY_BYTES, MAX_STATE_BYTES, MAX_TYPE_BYTES,
};
use wf_application::commands::flow::create_many::{CompactBatch, CompactItem};
use wf_application::commands::queue::{ByteSpan, PackedCreateFlows, PackedCreateItem};

use crate::codec::Reader;

use super::{CreateItem, CreateMany, RequestError};

#[cfg(test)]
mod tests;

/// Smallest item: an empty id and payload.
const MIN_ITEM_BYTES: usize = 8;
/// Most items allowed on the direct packed fast path.
const MAX_FAST_ITEMS: usize = 100_000;

/// Parses a compact `FLOW.CREATE_MANY` body.
///
/// # Errors
/// Refuses an unknown tag or marker and a truncated or over-long body.
pub fn compact_create_many(body: &[u8]) -> Result<CreateMany, RequestError> {
    read(body)
        .ok_or_else(|| RequestError::new("ERR native compact FLOW.CREATE_MANY payload is invalid"))
}

/// A compact `FLOW.CREATE_MANY` decoded directly for either the independent
/// packed queue fast path or the non-independent generic path without building
/// intermediate [`Term`] maps.
pub(crate) enum DirectCreateMany {
    Fast {
        request: PackedCreateFlows,
        ok_on_success: bool,
    },
    Generic {
        batch: CompactBatch,
    },
}

fn read_packed_create_items(
    reader: &mut Reader<'_>,
    count: usize,
    item_partitions: bool,
) -> Option<Vec<PackedCreateItem>> {
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        let id = reader.span()?;
        let partition = if item_partitions {
            Some(reader.span()?)
        } else {
            None
        };
        let payload = Some(reader.span()?);
        items.push(PackedCreateItem {
            id,
            partition,
            payload,
        });
    }
    reader.is_empty().then_some(items)
}

fn read_compact_items(
    reader: &mut Reader<'_>,
    count: usize,
    item_partitions: bool,
) -> Option<Vec<CompactItem>> {
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        let id = reader.bin()?.to_vec();
        let partition = if item_partitions {
            Some(reader.bin()?.to_vec())
        } else {
            None
        };
        let payload = Some(reader.bin()?.to_vec());
        items.push(CompactItem {
            id,
            partition_key: partition,
            payload,
        });
    }
    reader.is_empty().then_some(items)
}

fn to_compact_items(body: &[u8], items: Vec<PackedCreateItem>) -> Vec<CompactItem> {
    items
        .into_iter()
        .map(|item| CompactItem {
            id: item.id.slice(body).to_vec(),
            partition_key: item.partition.map(|span| span.slice(body).to_vec()),
            payload: item.payload.map(|span| span.slice(body).to_vec()),
        })
        .collect()
}

fn make_generic(
    body: &[u8],
    (flow_type, state, partition): (ByteSpan, ByteSpan, Option<ByteSpan>),
    (now_ms, run_at_ms, independent, ok_on_success): (Option<i64>, i64, bool, bool),
    items: Vec<CompactItem>,
) -> DirectCreateMany {
    DirectCreateMany::Generic {
        batch: CompactBatch {
            flow_type: flow_type.slice(body).to_vec(),
            state: state.slice(body).to_vec(),
            now_ms,
            run_at_ms: Some(run_at_ms),
            priority: 0,
            independent,
            ok_on_success,
            partition_key: partition.map(|span| span.slice(body).to_vec()),
            items,
        },
    }
}

fn valid_partition_span(body: &[u8], span: Option<ByteSpan>) -> bool {
    span.is_none_or(|span| {
        let bytes = span.slice(body);
        !bytes.is_empty() && bytes.len() <= MAX_PARTITION_KEY_BYTES
    })
}

/// Decodes a compact `FLOW.CREATE_MANY` body directly into its target command
/// representation.
pub(crate) fn compact_create_many_direct(
    body: &[u8],
    client_clock: bool,
) -> Result<DirectCreateMany, RequestError> {
    let invalid = || RequestError::new("ERR native compact FLOW.CREATE_MANY payload is invalid");
    let mut reader = Reader::new(body);
    let (batch_partition, item_partitions) = match reader.u8().ok_or_else(invalid)? {
        0x90 => (false, false),
        0x96 => (true, false),
        0x9E => (false, true),
        _ => return Err(invalid()),
    };
    let flow_type = reader.span().ok_or_else(invalid)?;
    let state = reader.span().ok_or_else(invalid)?;
    let partition = if batch_partition {
        reader.optional_span().map_err(|_| invalid())?
    } else {
        None
    };
    let now_ms = reader.i64().ok_or_else(invalid)?;
    let run_at_ms = reader.i64().ok_or_else(invalid)?;
    let independent = match reader.u8().ok_or_else(invalid)? {
        0 | 1 => false,
        2 => true,
        _ => return Err(invalid()),
    };
    let ok_on_success = match reader.u8().ok_or_else(invalid)? {
        0 => false,
        1 => true,
        _ => return Err(invalid()),
    };
    let count = reader.count(MIN_ITEM_BYTES).ok_or_else(invalid)?;
    let flow_type_bytes = flow_type.slice(body);
    let state_bytes = state.slice(body);
    let fast_header_ok = independent
        && !client_clock
        && count > 0
        && count <= MAX_FAST_ITEMS
        && !flow_type_bytes.is_empty()
        && flow_type_bytes.len() <= MAX_TYPE_BYTES
        && !state_bytes.is_empty()
        && state_bytes.len() <= MAX_STATE_BYTES
        && valid_partition_span(body, partition);
    if fast_header_ok {
        let items =
            read_packed_create_items(&mut reader, count, item_partitions).ok_or_else(invalid)?;
        let item_partitions_ok = !item_partitions
            || items
                .iter()
                .all(|item| valid_partition_span(body, item.partition));
        if item_partitions_ok {
            let run_at = u64::try_from(run_at_ms)
                .map_err(|_| RequestError::new("ERR flow run_at_ms must not be negative"))?;
            return Ok(DirectCreateMany::Fast {
                request: PackedCreateFlows {
                    data: Arc::from(body),
                    flow_type,
                    state,
                    partition,
                    run_at_ms: Some(run_at),
                    priority: 0,
                    items,
                },
                ok_on_success,
            });
        }
        return Ok(make_generic(
            body,
            (flow_type, state, partition),
            (None, run_at_ms, independent, ok_on_success),
            to_compact_items(body, items),
        ));
    }
    let items = read_compact_items(&mut reader, count, item_partitions).ok_or_else(invalid)?;
    Ok(make_generic(
        body,
        (flow_type, state, partition),
        (
            client_clock.then_some(now_ms),
            run_at_ms,
            independent,
            ok_on_success,
        ),
        items,
    ))
}

fn read(body: &[u8]) -> Option<CreateMany> {
    let mut reader = Reader::new(body);
    let (batch_partition, item_partitions) = match reader.u8()? {
        0x90 => (false, false),
        0x96 => (true, false),
        0x9E => (false, true),
        _ => return None,
    };
    let flow_type = reader.bin()?.to_vec();
    let state = reader.bin()?.to_vec();
    let partition_key = if batch_partition {
        reader.optional_bin().ok()?.map(<[u8]>::to_vec)
    } else {
        None
    };
    let now_ms = reader.i64()?;
    let run_at_ms = reader.i64()?;
    let independent = match reader.u8()? {
        0 | 1 => false,
        2 => true,
        _ => return None,
    };
    let ok_on_success = match reader.u8()? {
        0 => false,
        1 => true,
        _ => return None,
    };
    let count = reader.count(MIN_ITEM_BYTES)?;
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        let id = reader.bin()?.to_vec();
        let partition = if item_partitions {
            Some(reader.bin()?.to_vec())
        } else {
            None
        };
        items.push(CreateItem {
            id,
            partition_key: partition,
            payload: Some(reader.bin()?.to_vec()),
        });
    }
    reader.is_empty().then_some(CreateMany {
        flow_type,
        state,
        now_ms: Some(now_ms),
        run_at_ms: Some(run_at_ms),
        priority: 0,
        independent,
        ok_on_success,
        partition_key,
        items,
    })
}

fn entry(key: &str, value: Term) -> (Vec<u8>, Term) {
    (key.as_bytes().to_vec(), value)
}

impl CreateMany {
    /// The batch as the options of the generic command.
    #[must_use]
    pub fn options(&self) -> Term {
        let mut options = vec![
            entry("type", Term::Bin(self.flow_type.clone())),
            entry("state", Term::Bin(self.state.clone())),
            entry("independent", Term::Bool(self.independent)),
        ];
        if let Some(now) = self.now_ms {
            options.push(entry("now_ms", Term::Int(now)));
        }
        if let Some(at) = self.run_at_ms {
            options.push(entry("run_at_ms", Term::Int(at)));
        }
        if self.priority != 0 {
            options.push(entry("priority", Term::Int(self.priority)));
        }
        if self.ok_on_success {
            options.push(entry("return", Term::text("ok_on_success")));
        }
        if let Some(partition) = &self.partition_key {
            options.push(entry("partition_key", Term::Bin(partition.clone())));
        }
        let items = self.items.iter().map(item).collect();
        options.push(entry("items", Term::List(items)));
        Term::Map(options)
    }
}

/// An item as `[id]`, `[id, payload]` or `[id, partition, payload]`.
fn item(item: &CreateItem) -> Term {
    let mut fields = vec![Term::Bin(item.id.clone())];
    if let Some(partition) = &item.partition_key {
        fields.push(Term::Bin(partition.clone()));
    }
    match (&item.payload, &item.partition_key) {
        (Some(payload), _) => fields.push(Term::Bin(payload.clone())),
        (None, Some(_)) => fields.push(Term::Nil),
        (None, None) => {}
    }
    Term::List(fields)
}
