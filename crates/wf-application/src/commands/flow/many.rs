//! Batches of single-Flow mutations (ADR-014 step 3): `FLOW.COMPLETE_MANY`
//! (typed), `TRANSITION_MANY`, `RETRY_MANY`, `FAIL_MANY` and `CANCEL_MANY`.
//!
//! Each item becomes the options of one single-Flow mutation: the batch's
//! shared options, then the item's id, partition, lease token and fence. A
//! batch in one named partition that is not independent is all or nothing,
//! as in Elixir: it replies `OK` or the first item's error and changes
//! nothing. One whose items name their own partitions (`MIXED`) is all or
//! nothing per partition and replies per item (audit gap G27; Elixir's unit
//! is the shard); an independent batch decides each item alone.

use std::collections::HashSet;

use super::FlowError;
use super::mutate::{self, Mutation};
use super::term::Term;
use crate::commands::queue::ServiceError;

/// One batch.
#[derive(Clone, Debug, PartialEq)]
pub struct ManyMutation {
    /// The batch's partition; `None` when each item names its own (`MIXED`).
    pub partition_key: Option<Vec<u8>>,
    /// Items succeed or fail on their own.
    pub independent: bool,
    /// Reply with a single `OK` when every item succeeds.
    pub ok_on_success: bool,
    /// The mutations, in request order.
    pub items: Vec<Mutation>,
}

impl ManyMutation {
    /// Whether the batch is decided all or nothing.
    #[must_use]
    pub fn atomic(&self) -> bool {
        !self.independent && self.partition_key.is_some()
    }
}

/// The single-Flow command of a batch command.
#[must_use]
pub fn single(name: &str) -> Option<&'static str> {
    Some(match name {
        "FLOW.COMPLETE_MANY" => "FLOW.COMPLETE",
        "FLOW.TRANSITION_MANY" => "FLOW.TRANSITION",
        "FLOW.RETRY_MANY" => "FLOW.RETRY",
        "FLOW.RELEASE_MANY" => "FLOW.RELEASE",
        "FLOW.FAIL_MANY" => "FLOW.FAIL",
        "FLOW.CANCEL_MANY" => "FLOW.CANCEL",
        _ => return None,
    })
}

/// Ceiling on estimated expanded bytes of shared options cloned across batch
/// items: 64 MiB, the request bytes one connection may have in flight
/// (ADR-017), so a batch that names once what its items share holds no more
/// than one that repeats it.
pub(super) const MAX_EXPANDED_BATCH_BYTES: usize = 64 * 1024 * 1024;

/// Sums approximate byte sizes of shared `(key, value)` entries.
pub(super) fn shared_term_bytes<'a>(entries: impl Iterator<Item = &'a (Vec<u8>, Term)>) -> usize {
    entries.fold(0_usize, |total, (key, value)| {
        total
            .saturating_add(key.len())
            .saturating_add(value.approx_bytes())
    })
}

/// Refuses a batch whose shared fields cloned across `item_count` items would
/// exceed [`MAX_EXPANDED_BATCH_BYTES`].
pub(super) fn check_expanded_limit(
    shared_bytes: usize,
    item_count: usize,
) -> Result<(), FlowError> {
    if shared_bytes.saturating_mul(item_count) > MAX_EXPANDED_BATCH_BYTES {
        return Err(rejected("ERR batch expanded payload exceeds limit"));
    }
    Ok(())
}

fn rejected(text: &str) -> FlowError {
    FlowError::rejected(text.to_owned())
}

/// The item's own options, as Elixir's native server reads them: a map of
/// any options of the single command (audit gap G3), or a list whose order
/// depends on the command (G4): `[id, token, fence]` or `[id, partition,
/// token, fence]` for complete, retry and fail; `[id, fence, token]` or
/// `[id, partition, fence, token]` for a transition; `[id, fence]` or
/// `[id, partition, fence]` for a cancel.
fn item_entries(single: &str, item: &Term) -> Result<Vec<(Vec<u8>, Term)>, FlowError> {
    let order: (&[&str], &[&str]) = match single {
        "FLOW.TRANSITION" => (
            &["id", "fencing_token", "lease_token"],
            &["id", "partition_key", "fencing_token", "lease_token"],
        ),
        "FLOW.CANCEL" => (
            &["id", "fencing_token"],
            &["id", "partition_key", "fencing_token"],
        ),
        _ => (
            &["id", "lease_token", "fencing_token"],
            &["id", "partition_key", "lease_token", "fencing_token"],
        ),
    };
    match item {
        Term::List(fields) => {
            let keys = if fields.len() == order.0.len() {
                order.0
            } else if fields.len() == order.1.len() {
                order.1
            } else {
                return Err(rejected("ERR flow many item has wrong width"));
            };
            Ok(keys
                .iter()
                .zip(fields)
                .map(|(key, value)| (key.as_bytes().to_vec(), value.clone()))
                .collect())
        }
        Term::Map(entries) => Ok(entries.clone()),
        _ => Err(rejected("ERR flow many item must be a list or a map")),
    }
}

/// A batch's `return` mode (audit gap G29): `items` (the default) or
/// `ok_on_success`, which replies a single `OK` when every item succeeds.
///
/// # Errors
/// Any other mode, as Elixir refuses it.
pub fn ok_on_success(mode: Option<&Term>) -> Result<bool, FlowError> {
    match mode {
        None | Some(Term::Nil) => Ok(false),
        Some(Term::Bin(mode)) if mode.eq_ignore_ascii_case(b"items") => Ok(false),
        Some(Term::Bin(mode)) if mode.eq_ignore_ascii_case(b"ok_on_success") => Ok(true),
        Some(_) => Err(rejected("ERR flow return must be items or ok_on_success")),
    }
}

/// Reads one batch command.
///
/// # Errors
/// The Elixir server's refusal text for invalid options or items.
pub fn parse(name: &str, args: &Term) -> Result<ManyMutation, FlowError> {
    let single = single(name).ok_or_else(|| {
        FlowError::rejected(format!("ERR {name} is not supported by this server"))
    })?;
    let Term::Map(entries) = args else {
        return Err(FlowError::rejected(format!(
            "ERR native {name} payload must be a map"
        )));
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
    let ok_on_success = ok_on_success(get("return"))?;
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
    if items.len() > 100_000 {
        return Err(rejected("ERR flow batch item count exceeds maximum 100000"));
    }
    let shared_bytes = shared_term_bytes(
        entries
            .iter()
            .filter(|(key, _)| !matches!(key.as_slice(), b"independent" | b"return" | b"items")),
    );
    check_expanded_limit(shared_bytes, items.len())?;
    let shared: Vec<(Vec<u8>, Term)> = entries
        .iter()
        .filter(|(key, _)| !matches!(key.as_slice(), b"independent" | b"return" | b"items"))
        .cloned()
        .collect();
    let mut parsed = Vec::with_capacity(items.len());
    for item in items {
        let mut options = shared.clone();
        for (key, value) in item_entries(single, item)? {
            // A null partition names none: the item is in its batch's.
            if key == b"partition_key" && value == Term::Nil {
                continue;
            }
            options.retain(|(existing, _)| *existing != key);
            options.push((key, value));
        }
        parsed.push(mutate::parse(single, &Term::Map(options))?);
    }
    if !independent {
        let mut seen: HashSet<(&[u8], Option<&[u8]>)> = HashSet::with_capacity(parsed.len());
        for mutation in &parsed {
            if !seen.insert((mutation.id.as_slice(), mutation.partition_key.as_deref())) {
                return Err(rejected("ERR flow duplicate id in batch"));
            }
        }
    }
    Ok(ManyMutation {
        partition_key,
        independent,
        ok_on_success,
        items: parsed,
    })
}

/// The reply to a batch from its per-item outcomes, as Elixir replies.
///
/// # Errors
/// An atomic batch's first error.
pub fn reply(
    batch: &ManyMutation,
    outcomes: Vec<Result<Term, ServiceError>>,
) -> Result<Term, ServiceError> {
    let all_ok = outcomes.iter().all(Result::is_ok);
    if batch.atomic() {
        return match outcomes.into_iter().find_map(Result::err) {
            Some(error) => Err(error),
            None => Ok(Term::text("OK")),
        };
    }
    if all_ok {
        return Ok(if batch.ok_on_success || !batch.independent {
            Term::text("OK")
        } else {
            Term::List(outcomes.iter().map(|_| Term::text("OK")).collect())
        });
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

#[cfg(test)]
mod tests {
    use super::super::term::map;
    use super::super::{children, create_many};
    use super::{Term, check_expanded_limit, parse};

    #[test]
    fn create_many_rejects_shared_field_amplification_before_cloning() {
        let items: Vec<Term> = (0..1_000)
            .map(|idx| Term::Bin(format!("f-{idx}").into_bytes()))
            .collect();
        let args = map(vec![
            ("type", Term::text("jobs")),
            ("state", Term::text("queued")),
            ("payload", Term::Bin(vec![b'x'; 70 * 1024])),
            ("items", Term::List(items)),
        ]);
        let err = create_many::parse(&args).err();
        assert_eq!(
            err.map(|e| e.to_string()).as_deref(),
            Some("ERR batch expanded payload exceeds limit")
        );

        // Reasonable shared fields stay accepted.
        let small = map(vec![
            ("type", Term::text("jobs")),
            ("state", Term::text("queued")),
            ("payload", Term::Bin(vec![b'x'; 128])),
            ("items", Term::List(vec![Term::text("f-1")])),
        ]);
        assert!(create_many::parse(&small).is_ok());
    }

    /// Batches that say once what every item shares: a 4 KiB payload for
    /// 10,000 Flows, and the most items with attributes and a retry policy.
    #[test]
    fn a_batch_of_flows_that_share_a_modest_payload_or_options_is_taken() {
        for (items, shared) in [(10_000, 4 * 1024), (100_000, 512)] {
            assert_eq!(check_expanded_limit(shared, items), Ok(()), "{items}");
        }
    }

    #[test]
    fn many_mutation_rejects_shared_field_amplification_before_cloning() {
        let items: Vec<Term> = (0..1_000)
            .map(|idx| {
                Term::List(vec![
                    Term::Bin(format!("f-{idx}").into_bytes()),
                    Term::text("tok"),
                    Term::Int(1),
                ])
            })
            .collect();
        let args = map(vec![
            ("result", Term::Bin(vec![b'r'; 70 * 1024])),
            ("items", Term::List(items)),
        ]);
        let err = parse("FLOW.COMPLETE_MANY", &args).err();
        assert_eq!(
            err.map(|e| e.to_string()).as_deref(),
            Some("ERR batch expanded payload exceeds limit")
        );

        let small = map(vec![
            ("result", Term::Bin(vec![b'r'; 64])),
            (
                "items",
                Term::List(vec![Term::List(vec![
                    Term::text("f-1"),
                    Term::text("tok"),
                    Term::Int(1),
                ])]),
            ),
        ]);
        assert!(parse("FLOW.COMPLETE_MANY", &small).is_ok());
    }

    #[test]
    fn spawn_children_rejects_shared_field_amplification_before_cloning() {
        let kids: Vec<Term> = (0..1_000)
            .map(|idx| map(vec![("id", Term::Bin(format!("c-{idx}").into_bytes()))]))
            .collect();
        let args = map(vec![
            ("id", Term::text("parent")),
            ("partition_key", Term::text("p1")),
            ("group_id", Term::text("g1")),
            ("fencing_token", Term::Int(1)),
            ("type", Term::text("jobs")),
            ("success", Term::text("done")),
            ("failure", Term::text("failed")),
            ("payload", Term::Bin(vec![b'p'; 70 * 1024])),
            ("children", Term::List(kids)),
        ]);
        let err = children::parse(&args).err();
        assert_eq!(
            err.map(|e| e.to_string()).as_deref(),
            Some("ERR batch expanded payload exceeds limit")
        );

        let small = map(vec![
            ("id", Term::text("parent")),
            ("partition_key", Term::text("p1")),
            ("group_id", Term::text("g1")),
            ("fencing_token", Term::Int(1)),
            ("type", Term::text("jobs")),
            ("success", Term::text("done")),
            ("failure", Term::text("failed")),
            ("payload", Term::Bin(vec![b'p'; 64])),
            (
                "children",
                Term::List(vec![map(vec![("id", Term::text("c-1"))])]),
            ),
        ]);
        assert!(children::parse(&small).is_ok());
    }
}
