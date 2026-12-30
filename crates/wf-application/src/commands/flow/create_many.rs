//! `FLOW.CREATE_MANY` beyond the queue fast path (audit gap G2), as
//! Elixir's `flow_create_many` decides it.
//!
//! Each item becomes the options of one `FLOW.CREATE`: the batch's shared
//! options, then the item's own: a map of any create options, or a list
//! `[id]`, `[id, payload]` or `[id, partition, payload]`. A batch that names
//! its partition and is not independent is all or nothing. A batch without
//! one (`MIXED`) is all or nothing per shard group: a failing group's items
//! all fail, other groups are created. An independent batch decides each
//! item alone. Ids repeat only in independent batches.

use std::collections::{BTreeMap, HashSet};

use super::create::{
    self, CreateFlow, MAX_PARTITION_KEY_BYTES, MAX_STATE_BYTES, MAX_TYPE_BYTES, bounded,
};
use super::meta::Attributes;
use super::term::Term;
use super::{FlowError, MAX_EXACT, MAX_FLOW_ID_BYTES, value_codec};
use crate::commands::queue::ServiceError;

/// Most items one batch takes.
const MAX_ITEMS: usize = 100_000;

/// One batch of creates.
#[derive(Clone, Debug, PartialEq)]
pub struct CreateMany {
    /// The batch's partition; `None` when each item names its own or gets
    /// an auto bucket.
    pub partition_key: Option<Vec<u8>>,
    /// Items succeed or fail on their own.
    pub independent: bool,
    /// Reply with a single `OK` when every item succeeds.
    pub ok_on_success: bool,
    /// The creates, in request order.
    pub items: Vec<CreateFlow>,
}

impl CreateMany {
    /// Whether the whole batch is decided all or nothing.
    #[must_use]
    pub const fn atomic(&self) -> bool {
        !self.independent && self.partition_key.is_some()
    }
}

fn rejected(text: &str) -> FlowError {
    FlowError::rejected(text.to_owned())
}

/// The item's own options.
fn item_entries(item: &Term) -> Result<Vec<(Vec<u8>, Term)>, FlowError> {
    let named = |key: &str, value: &Term| (key.as_bytes().to_vec(), value.clone());
    match item {
        Term::Bin(_) => Ok(vec![named("id", item)]),
        Term::List(fields) => match fields.as_slice() {
            [id] => Ok(vec![named("id", id)]),
            [id, payload] => Ok(vec![named("id", id), named("payload", payload)]),
            [id, partition, payload] => Ok(vec![
                named("id", id),
                named("partition_key", partition),
                named("payload", payload),
            ]),
            _ => Err(rejected("ERR native flow item is invalid")),
        },
        Term::Map(entries) => Ok(entries.clone()),
        _ => Err(rejected("ERR native flow item is invalid")),
    }
}

/// Reads one batch.
///
/// # Errors
/// The Elixir server's refusal text for invalid options or items.
pub fn parse(args: &Term) -> Result<CreateMany, FlowError> {
    let Term::Map(entries) = args else {
        return Err(rejected(
            "ERR native FLOW.CREATE_MANY payload must be a map",
        ));
    };
    let get = |key: &str| {
        entries
            .iter()
            .find(|(name, _)| name.as_slice() == key.as_bytes())
            .map(|(_, value)| value)
    };
    let independent = match get("independent") {
        None | Some(Term::Nil) => false,
        Some(Term::Bool(value)) => *value,
        Some(_) => return Err(FlowError::flow("independent", "must be a boolean")),
    };
    let ok_on_success = super::many::ok_on_success(get("return"))?;
    let partition_key = match get("partition_key") {
        None | Some(Term::Nil) => None,
        Some(Term::Bin(key)) if !key.is_empty() => Some(key.clone()),
        Some(_) => {
            return Err(FlowError::flow(
                "partition_key",
                "must be a non-empty string",
            ));
        }
    };
    let items = match get("items") {
        Some(Term::List(items)) if !items.is_empty() => items,
        _ => return Err(rejected("ERR flow items must be a non-empty list")),
    };
    if items.len() > MAX_ITEMS {
        return Err(rejected("ERR flow batch item count exceeds maximum 100000"));
    }
    let shared_bytes = super::many::shared_term_bytes(
        entries
            .iter()
            .filter(|(key, _)| !matches!(key.as_slice(), b"independent" | b"return" | b"items")),
    );
    super::many::check_expanded_limit(shared_bytes, items.len())?;
    let shared: Vec<(Vec<u8>, Term)> = entries
        .iter()
        .filter(|(key, _)| !matches!(key.as_slice(), b"independent" | b"return" | b"items"))
        .cloned()
        .collect();
    let mut parsed = Vec::with_capacity(items.len());
    for item in items {
        let mut options = shared.clone();
        for (key, value) in item_entries(item)? {
            // A null partition names none: the item is in its batch's.
            if key == b"partition_key" && value == Term::Nil {
                continue;
            }
            options.retain(|(existing, _)| *existing != key);
            options.push((key, value));
        }
        parsed.push(create::parse(&Term::Map(options))?);
    }
    if !independent {
        check_unique(&parsed)?;
    }
    Ok(CreateMany {
        partition_key,
        independent,
        ok_on_success,
        items: parsed,
    })
}

/// One compact item to create without building intermediate [`Term`] maps.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactItem {
    /// Flow id.
    pub id: Vec<u8>,
    /// Per-item partition, if given.
    pub partition_key: Option<Vec<u8>>,
    /// Raw payload bytes, if any.
    pub payload: Option<Vec<u8>>,
}

/// Compact `FLOW.CREATE_MANY` inputs decoded directly from the wire.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactBatch {
    /// Flow type.
    pub flow_type: Vec<u8>,
    /// Initial state.
    pub state: Vec<u8>,
    /// Client clock reading (already stripped when client clocks are disabled).
    pub now_ms: Option<i64>,
    /// First eligible time.
    pub run_at_ms: Option<i64>,
    /// Claim priority.
    pub priority: i64,
    /// Items succeed or fail on their own.
    pub independent: bool,
    /// Reply with a single `OK` when every item succeeds.
    pub ok_on_success: bool,
    /// Batch-level partition key.
    pub partition_key: Option<Vec<u8>>,
    /// Items in request order.
    pub items: Vec<CompactItem>,
}

fn non_neg_exact(key: &str, value: Option<i64>) -> Result<Option<u64>, FlowError> {
    let Some(value) = value else {
        return Ok(None);
    };
    match u64::try_from(value) {
        Ok(value) if value <= MAX_EXACT => Ok(Some(value)),
        Ok(_) => Err(FlowError::flow(
            key,
            &format!("exceeds maximum {MAX_EXACT}"),
        )),
        Err(_) => Err(FlowError::flow(key, "must be a non-negative integer")),
    }
}

fn check_unique(parsed: &[CreateFlow]) -> Result<(), FlowError> {
    let mut seen: HashSet<(&[u8], Option<&[u8]>)> = HashSet::with_capacity(parsed.len());
    for create in parsed {
        if !seen.insert((create.id.as_slice(), create.partition_key.as_deref())) {
            return Err(rejected("ERR flow duplicate id in batch"));
        }
    }
    Ok(())
}

struct SharedCompact {
    flow_type: Vec<u8>,
    state: Vec<u8>,
    now_ms: Option<u64>,
    run_at_ms: Option<u64>,
    priority: u8,
    partition_key: Option<Vec<u8>>,
}

fn validate_shared(batch: &CompactBatch) -> Result<SharedCompact, FlowError> {
    if let Some(ref key) = batch.partition_key
        && key.is_empty()
    {
        return Err(FlowError::flow(
            "partition_key",
            "must be a non-empty string",
        ));
    }
    if batch.items.is_empty() {
        return Err(rejected("ERR flow items must be a non-empty list"));
    }
    if batch.items.len() > MAX_ITEMS {
        return Err(rejected("ERR flow batch item count exceeds maximum 100000"));
    }
    if batch.flow_type.is_empty() {
        return Err(FlowError::flow("type", "must be a non-empty string"));
    }
    bounded("type", Some(&batch.flow_type), MAX_TYPE_BYTES)?;
    if batch.state.is_empty() {
        return Err(FlowError::flow("state", "must be a non-empty string"));
    }
    bounded("state", Some(&batch.state), MAX_STATE_BYTES)?;
    if batch.state.as_slice() == b"running" {
        return Err(rejected(
            "ERR flow running state is only entered by FLOW.CLAIM_DUE",
        ));
    }
    let now_ms = non_neg_exact("now_ms", batch.now_ms)?;
    let run_at_ms = non_neg_exact("run_at_ms", batch.run_at_ms)?.or(now_ms);
    let priority = u8::try_from(batch.priority)
        .ok()
        .filter(|value| *value <= 2)
        .ok_or_else(|| FlowError::flow("priority", "must be between 0 and 2"))?;
    bounded(
        "partition_key",
        batch.partition_key.as_deref(),
        MAX_PARTITION_KEY_BYTES,
    )?;
    if batch.flow_type.as_slice() == super::schedule::SCHEDULE_TYPE.as_bytes() {
        return Err(rejected("ERR flow type is reserved for internal use"));
    }
    super::fork::reject_reserved(&batch.flow_type, batch.partition_key.as_deref())?;
    Ok(SharedCompact {
        flow_type: batch.flow_type.clone(),
        state: batch.state.clone(),
        now_ms,
        run_at_ms,
        priority,
        partition_key: batch.partition_key.clone(),
    })
}

fn build_compact_item(shared: &SharedCompact, item: CompactItem) -> Result<CreateFlow, FlowError> {
    if item.id.is_empty() {
        return Err(rejected("ERR flow id must be a non-empty string"));
    }
    bounded("id", Some(&item.id), MAX_FLOW_ID_BYTES)?;
    if item
        .id
        .starts_with(super::schedule::FLOW_ID_PREFIX.as_bytes())
    {
        return Err(rejected("ERR flow id is reserved for internal use"));
    }
    let item_pk = match item.partition_key {
        Some(key) if key.is_empty() => {
            return Err(FlowError::flow(
                "partition_key",
                "must be a non-empty string or :global",
            ));
        }
        Some(key) => {
            bounded("partition_key", Some(&key), MAX_PARTITION_KEY_BYTES)?;
            super::fork::reject_reserved(&shared.flow_type, Some(&key))?;
            Some(key)
        }
        None => shared.partition_key.clone(),
    };
    Ok(CreateFlow {
        id: item.id,
        flow_type: shared.flow_type.clone(),
        state: shared.state.clone(),
        partition_key: item_pk,
        payload: item.payload.map(value_codec::escape),
        parent_flow_id: None,
        root_flow_id: None,
        correlation_id: None,
        idempotent: false,
        now_ms: shared.now_ms,
        run_at_ms: shared.run_at_ms,
        priority: shared.priority,
        retention_ttl_ms: None,
        max_active_ms: None,
        history_hot_max_events: None,
        history_max_events: None,
        attributes: Attributes::new(),
        state_meta: BTreeMap::new(),
        values: BTreeMap::new(),
        value_refs: BTreeMap::new(),
        payload_ref: None,
        reader: None,
    })
}

/// Builds a [`CreateMany`] directly from a compact request without creating
/// intermediate [`Term`] maps per item.
///
/// # Errors
/// The Elixir server's refusal text for invalid options, items or duplicate
/// ids.
pub fn from_compact(batch: CompactBatch) -> Result<CreateMany, FlowError> {
    let shared = validate_shared(&batch)?;
    let mut parsed = Vec::with_capacity(batch.items.len());
    for item in batch.items {
        parsed.push(build_compact_item(&shared, item)?);
    }
    if !batch.independent {
        check_unique(&parsed)?;
    }
    Ok(CreateMany {
        partition_key: batch.partition_key,
        independent: batch.independent,
        ok_on_success: batch.ok_on_success,
        items: parsed,
    })
}

/// The reply from the per-item outcomes, as for the other batches.
///
/// # Errors
/// An atomic batch's first error.
pub fn reply(
    batch: &CreateMany,
    outcomes: Vec<Result<Term, ServiceError>>,
) -> Result<Term, ServiceError> {
    if batch.atomic() {
        return match outcomes.into_iter().find_map(Result::err) {
            Some(error) => Err(error),
            None => Ok(Term::text("OK")),
        };
    }
    if outcomes.iter().all(Result::is_ok) && (batch.ok_on_success || !batch.independent) {
        return Ok(Term::text("OK"));
    }
    Ok(Term::List(
        outcomes
            .into_iter()
            .map(|outcome| match outcome {
                Ok(_) => Term::text("ok"),
                Err(error) => Term::List(vec![
                    Term::text("error"),
                    Term::Bin(error.to_string().into_bytes()),
                ]),
            })
            .collect(),
    ))
}
