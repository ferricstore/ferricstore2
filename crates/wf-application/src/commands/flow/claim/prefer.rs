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
/// Most raw partition names accepted in `prefer_partitions` before
/// deduplication, bounding per-request allocation and CPU work.
pub const MAX_RAW_PREFER_PARTITIONS: usize = 64;

/// The preference of a claim over `scope` that names `partitions`, best
/// first, and perhaps its window; `None` when it names no partition.
///
/// # Errors
/// More raw names than [`MAX_RAW_PREFER_PARTITIONS`], more distinct partitions
/// than [`Preference::MAX_PARTITIONS`], an empty name, one outside `scope`,
/// and a window of no time or past the longest.
pub fn preference(
    names: &[Vec<u8>],
    window_ms: Option<u64>,
    scope: &Scope,
) -> Result<Option<Box<Preference>>, FlowError> {
    if names.len() > MAX_RAW_PREFER_PARTITIONS {
        return Err(too_many());
    }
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
            return Err(too_many());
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
        Some(Term::List(items)) if items.len() > MAX_RAW_PREFER_PARTITIONS => {
            return Err(too_many());
        }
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

fn too_many() -> FlowError {
    FlowError::flow(
        PARTITIONS,
        &format!("exceeds maximum {}", Preference::MAX_PARTITIONS),
    )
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

#[cfg(test)]
mod raw_cap_tests {
    use super::super::parse as parse_claim;
    use super::{MAX_RAW_PREFER_PARTITIONS, Scope, preference};
    use crate::commands::flow::Term;
    use crate::commands::flow::text;
    use crate::commands::queue::{Partition, Preference};

    #[test]
    fn raw_prefer_partitions_cap_rejects_excess_duplicates_before_allocating()
    -> Result<(), Box<dyn std::error::Error>> {
        let scope: Scope = (None, true);
        let at_cap = vec![b"p1".to_vec(); MAX_RAW_PREFER_PARTITIONS];
        let parsed = preference(&at_cap, None, &scope)?.ok_or("expected preference")?;
        assert_eq!(parsed.partitions, vec![Partition::parse(b"p1")]);

        let over_cap = vec![b"p1".to_vec(); MAX_RAW_PREFER_PARTITIONS.saturating_add(1)];
        let err = preference(&over_cap, None, &scope)
            .err()
            .ok_or("expected rejection over raw cap")?;
        assert_eq!(
            err.to_string(),
            format!(
                "ERR flow prefer_partitions exceeds maximum {}",
                Preference::MAX_PARTITIONS
            )
        );

        // Typed map path (`named`) rejects >64 duplicates before cloning items.
        let list = Term::List(vec![
            Term::text("p1");
            MAX_RAW_PREFER_PARTITIONS.saturating_add(1)
        ]);
        let map = Term::Map(vec![
            (b"type".to_vec(), Term::text("jobs")),
            (b"worker".to_vec(), Term::text("w")),
            (b"partition_key".to_vec(), Term::text("ANY")),
            (b"prefer_partitions".to_vec(), list),
        ]);
        let err = parse_claim("FLOW.CLAIM_DUE", &map)
            .err()
            .ok_or("expected named rejection over raw cap")?;
        assert_eq!(
            err.to_string(),
            format!(
                "ERR flow prefer_partitions exceeds maximum {}",
                Preference::MAX_PARTITIONS
            )
        );

        // Text path rejects counts above MAX_RAW_PREFER_PARTITIONS before allocating.
        let over_str = MAX_RAW_PREFER_PARTITIONS.saturating_add(1).to_string();
        let mut words = vec![
            Term::text("jobs"),
            Term::text("PARTITION"),
            Term::text("ANY"),
            Term::text("WORKER"),
            Term::text("w"),
            Term::text("PREFER_PARTITIONS"),
            Term::text(&over_str),
        ];
        words.extend(std::iter::repeat_n(
            Term::text("p1"),
            MAX_RAW_PREFER_PARTITIONS.saturating_add(1),
        ));
        let err = text::parse(b"FLOW.CLAIM_DUE", &words)
            .err()
            .ok_or("expected text rejection over raw cap")?;
        assert_eq!(
            err.to_string(),
            format!(
                "ERR flow prefer_partitions exceeds maximum {}",
                Preference::MAX_PARTITIONS
            )
        );

        let huge = vec![
            Term::text("jobs"),
            Term::text("WORKER"),
            Term::text("w"),
            Term::text("PREFER_PARTITIONS"),
            Term::text("4000000"),
            Term::text("p1"),
        ];
        let err = text::parse(b"FLOW.CLAIM_DUE", &huge)
            .err()
            .ok_or("expected text rejection for huge count")?;
        assert_eq!(
            err.to_string(),
            format!(
                "ERR flow prefer_partitions exceeds maximum {}",
                Preference::MAX_PARTITIONS
            )
        );
        Ok(())
    }
}
