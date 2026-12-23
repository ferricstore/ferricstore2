//! The partitions a claim prefers (ADR-050).

use super::super::FlowError;
use super::super::opts::Opts;
use super::super::term::Term;
use super::Scope;
use crate::commands::queue::{Partition, Preference};

#[cfg(test)]
mod tests;

const PARTITIONS: &str = "prefer_partitions";
const WINDOW: &str = "prefer_window_ms";
/// Most characters of a refused partition's name in the refusal.
const SHOWN: usize = 64;

/// The preference of a claim over `scope` that names `partitions`, best
/// first, and perhaps its window; `None` when it names no partition.
///
/// # Errors
/// More partitions than [`Preference::MAX_PARTITIONS`], an empty name, one
/// outside `scope`, and a window of no time or past the longest.
pub fn preference(
    names: &[Vec<u8>],
    window_ms: Option<u64>,
    scope: &Scope,
) -> Result<Option<Box<Preference>>, FlowError> {
    let window_ms = match window_ms {
        Some(0) => return Err(FlowError::flow(WINDOW, "must be a positive integer")),
        Some(window) if window > Preference::MAX_WINDOW_MS => {
            return Err(FlowError::flow(
                WINDOW,
                &format!("exceeds maximum {}", Preference::MAX_WINDOW_MS),
            ));
        }
        window => window.unwrap_or(Preference::DEFAULT_WINDOW_MS),
    };
    let mut partitions = Vec::new();
    for name in names {
        if name.is_empty() {
            return Err(not_names());
        }
        let partition = Partition::parse(name);
        if !in_scope(scope, name, &partition) {
            return Err(outside(name));
        }
        if partitions.contains(&partition) {
            continue;
        }
        if partitions.len() == Preference::MAX_PARTITIONS {
            return Err(FlowError::flow(
                PARTITIONS,
                &format!("exceeds maximum {}", Preference::MAX_PARTITIONS),
            ));
        }
        partitions.push(partition);
    }
    Ok((!partitions.is_empty()).then(|| {
        Box::new(Preference {
            partitions,
            window_ms,
            from_ms: None,
        })
    }))
}

/// The preference `prefer_partitions` and `prefer_window_ms` name.
pub(super) fn named(opts: &Opts<'_>, scope: &Scope) -> Result<Option<Box<Preference>>, FlowError> {
    let window_ms = opts.positive_integer(WINDOW)?;
    let names = match opts.get(PARTITIONS) {
        None | Some(Term::Nil) => Vec::new(),
        Some(Term::List(items)) => items
            .iter()
            .map(|item| match item {
                Term::Bin(name) => Ok(name.clone()),
                _ => Err(not_names()),
            })
            .collect::<Result<_, _>>()?,
        Some(_) => return Err(not_names()),
    };
    preference(&names, window_ms, scope)
}

fn in_scope((listed, any): &Scope, name: &[u8], partition: &Partition) -> bool {
    match listed {
        Some(listed) => listed.iter().any(|listed| listed == name),
        None => *any || matches!(partition, Partition::Auto(_)),
    }
}

fn not_names() -> FlowError {
    FlowError::flow(PARTITIONS, "must be a list of non-empty strings")
}

fn outside(name: &[u8]) -> FlowError {
    let name: String = String::from_utf8_lossy(name).chars().take(SHOWN).collect();
    FlowError::flow(
        PARTITIONS,
        &format!(
            "names '{name}', which this claim does not take from; claim partition_key ANY or \
             list it in partition_keys"
        ),
    )
}
