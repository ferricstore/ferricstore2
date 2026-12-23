//! The partitions a claim may take Flows from.

use super::super::FlowError;
use super::super::create::partition_key;
use super::super::opts::Opts;
use super::super::term::Term;

/// Most states times partitions one claim names.
const MAX_FOOTPRINT: usize = 64;

/// Listed partitions, and whether every partition is allowed.
pub type Scope = (Option<Vec<Vec<u8>>>, bool);

/// The scope of a claim's single partition key, as Elixir reads it: `ANY`
/// is every partition, `AUTO` or none the auto partitions, `GLOBAL` the
/// unpartitioned Flows this node never has; any other name is that
/// partition. Returns the listed partitions and whether any is allowed.
#[must_use]
pub fn scope(partition_key: Option<&[u8]>) -> Scope {
    match partition_key {
        None => (None, false),
        Some(key) if key.eq_ignore_ascii_case(b"ANY") => (None, true),
        Some(key) if key.eq_ignore_ascii_case(b"AUTO") => (None, false),
        Some(key) if key.eq_ignore_ascii_case(b"GLOBAL") => (Some(Vec::new()), false),
        Some(key) => (Some(vec![key.to_vec()]), false),
    }
}

/// Owned version of [`scope`] for a single client-named partition key.
#[must_use]
pub fn scope_owned(key: Vec<u8>) -> Scope {
    if key.eq_ignore_ascii_case(b"ANY") {
        (None, true)
    } else if key.eq_ignore_ascii_case(b"AUTO") {
        (None, false)
    } else if key.eq_ignore_ascii_case(b"GLOBAL") {
        (Some(Vec::new()), false)
    } else {
        (Some(vec![key]), false)
    }
}

/// The scope the `partition_key` or `partition_keys` of `opts` name.
pub(super) fn named(opts: &Opts<'_>) -> Result<Scope, FlowError> {
    let Some(keys) = opts.get("partition_keys") else {
        return Ok(scope(partition_key(opts)?.as_deref()));
    };
    if opts.has("partition_key") {
        return Err(FlowError::rejected(
            "ERR flow partition_key and partition_keys are mutually exclusive".to_owned(),
        ));
    }
    match keys {
        Term::List(items) if !items.is_empty() => items
            .iter()
            .map(|item| match item {
                Term::Bin(key) if !key.is_empty() => Ok(key.clone()),
                _ => Err(FlowError::flow(
                    "partition_keys",
                    "must contain non-empty strings",
                )),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(|mut keys| {
                keys.dedup();
                (Some(keys), false)
            }),
        _ => Err(FlowError::flow(
            "partition_keys",
            "must be a non-empty list",
        )),
    }
}

/// Elixir's claim filter footprint (audit gap G34): the states named times
/// the partitions named stay within 64, each counting at least one.
pub(super) fn footprint(states: usize, partitions: usize) -> Result<(), FlowError> {
    if states.max(1) > MAX_FOOTPRINT.checked_div(partitions.max(1)).unwrap_or(0) {
        return Err(FlowError::rejected(format!(
            "ERR flow claim filter footprint exceeds maximum {MAX_FOOTPRINT}"
        )));
    }
    Ok(())
}
