//! The partitions and states a claim prefers (ADR-050, ADR-066).

use super::super::FlowError;
use super::super::opts::Opts;
use super::super::term::Term;
use super::Scope;
use crate::commands::queue::{Partition, Preference};

#[cfg(test)]
mod tests;

const PARTITIONS: &str = "prefer_partitions";
const STATES: &str = "prefer_states";
const WINDOW: &str = "prefer_window_ms";
/// Most characters of a refused name in the refusal.
const SHOWN: usize = 64;
/// Most raw names accepted in `prefer_partitions` before deduplication,
/// bounding per-request allocation and CPU work.
pub const MAX_RAW_PREFER_PARTITIONS: usize = 64;
/// Most raw names accepted in `prefer_states`, as for partitions.
pub const MAX_RAW_PREFER_STATES: usize = 64;

/// What a claim asks to prefer, as it was sent.
#[derive(Clone, Copy, Debug, Default)]
pub struct Asked<'a> {
    /// `prefer_partitions`, best first.
    pub partitions: &'a [Vec<u8>],
    /// `prefer_states`, best first.
    pub states: &'a [Vec<u8>],
    /// `prefer_window_ms`.
    pub window_ms: Option<u64>,
}

/// The preference of a claim over `scope` that takes from `states` (any but
/// `running` when empty); `None` when it asks for none.
///
/// # Errors
/// In either list more raw names than [`MAX_RAW_PREFER_PARTITIONS`] or
/// [`MAX_RAW_PREFER_STATES`], more distinct ones than
/// [`Preference::MAX_PARTITIONS`] or [`Preference::MAX_STATES`], an empty name,
/// and one the claim does not take from; more pairs than
/// [`Preference::MAX_PAIRS`]; and a window of no time or past the longest.
pub fn preference(
    asked: &Asked<'_>,
    scope: &Scope,
    states: &[Vec<u8>],
) -> Result<Option<Box<Preference>>, FlowError> {
    if asked.partitions.len() > MAX_RAW_PREFER_PARTITIONS {
        return Err(too_many(PARTITIONS));
    }
    if asked.states.len() > MAX_RAW_PREFER_STATES {
        return Err(too_many(STATES));
    }
    let window_ms = match asked.window_ms {
        Some(0) => return Err(FlowError::flow(WINDOW, "must be a positive integer")),
        Some(window) if window > Preference::MAX_WINDOW_MS => {
            return Err(FlowError::flow(
                WINDOW,
                &format!("exceeds maximum {}", Preference::MAX_WINDOW_MS),
            ));
        }
        window => window.unwrap_or(Preference::DEFAULT_WINDOW_MS),
    };
    let preferred = Preference {
        partitions: distinct(PARTITIONS, asked.partitions, |name| {
            let partition = Partition::parse(name);
            in_scope(scope, name, &partition).then_some(partition)
        })?,
        states: distinct(STATES, asked.states, |name| {
            taken(states, name).then(|| name.to_vec())
        })?,
        window_ms,
        from_ms: None,
    };
    let (partitions, states) = (preferred.partitions.len(), preferred.states.len());
    if partitions.saturating_mul(states) > Preference::MAX_PAIRS {
        return Err(FlowError::flow(
            &format!("{PARTITIONS} times {STATES}"),
            &format!("exceeds maximum {}", Preference::MAX_PAIRS),
        ));
    }
    Ok((partitions > 0 || states > 0).then(|| Box::new(preferred)))
}

/// The distinct names of `option` as `read` gives them, which gives none for a
/// name the claim does not take from.
fn distinct<T: PartialEq>(
    option: &str,
    names: &[Vec<u8>],
    read: impl Fn(&[u8]) -> Option<T>,
) -> Result<Vec<T>, FlowError> {
    let most = most(option);
    let mut kept = Vec::new();
    for name in names {
        if name.is_empty() {
            return Err(not_names(option));
        }
        let value = read(name).ok_or_else(|| outside(option, name))?;
        if kept.contains(&value) {
            continue;
        }
        if kept.len() == most {
            return Err(too_many(option));
        }
        kept.push(value);
    }
    Ok(kept)
}

/// The preference the options of a claim over `scope` and `states` name.
pub(super) fn named(
    opts: &Opts<'_>,
    scope: &Scope,
    states: &[Vec<u8>],
) -> Result<Option<Box<Preference>>, FlowError> {
    let window_ms = opts.positive_integer(WINDOW)?;
    let asked = Asked {
        partitions: &names(opts, PARTITIONS, MAX_RAW_PREFER_PARTITIONS)?,
        states: &names(opts, STATES, MAX_RAW_PREFER_STATES)?,
        window_ms,
    };
    preference(&asked, scope, states)
}

fn names(opts: &Opts<'_>, option: &str, most: usize) -> Result<Vec<Vec<u8>>, FlowError> {
    match opts.get(option) {
        None | Some(Term::Nil) => Ok(Vec::new()),
        Some(Term::List(items)) if items.len() > most => Err(too_many(option)),
        Some(Term::List(items)) => items
            .iter()
            .map(|item| match item {
                Term::Bin(name) => Ok(name.clone()),
                _ => Err(not_names(option)),
            })
            .collect(),
        Some(_) => Err(not_names(option)),
    }
}

fn in_scope((listed, any): &Scope, name: &[u8], partition: &Partition) -> bool {
    match listed {
        Some(listed) => listed.iter().any(|listed| listed == name),
        None => *any || matches!(partition, Partition::Auto(_)),
    }
}

/// Whether a claim that names `states` takes due Flows of `name`. None is in
/// `running`, and `any` is no state's name but the word for all.
fn taken(states: &[Vec<u8>], name: &[u8]) -> bool {
    name != b"running"
        && !name.eq_ignore_ascii_case(b"any")
        && (states.is_empty() || states.iter().any(|state| state == name))
}

fn most(option: &str) -> usize {
    if option == STATES {
        Preference::MAX_STATES
    } else {
        Preference::MAX_PARTITIONS
    }
}

/// The refusal of more names than `option` takes.
pub(in super::super) fn too_many(option: &str) -> FlowError {
    FlowError::flow(option, &format!("exceeds maximum {}", most(option)))
}

fn not_names(option: &str) -> FlowError {
    FlowError::flow(option, "must be a list of non-empty strings")
}

fn outside(option: &str, name: &[u8]) -> FlowError {
    let name: String = String::from_utf8_lossy(name).chars().take(SHOWN).collect();
    let instead = if option == STATES {
        "state ANY or list it in states"
    } else {
        "partition_key ANY or list it in partition_keys"
    };
    FlowError::flow(
        option,
        &format!("names '{name}', which this claim does not take from; claim {instead}"),
    )
}

#[cfg(test)]
mod raw_cap_tests {
    use super::super::parse as parse_claim;
    use super::{Asked, MAX_RAW_PREFER_PARTITIONS, Scope, preference};
    use crate::commands::flow::Term;
    use crate::commands::flow::text;
    use crate::commands::queue::{Partition, Preference};

    fn asked(partitions: &[Vec<u8>]) -> Asked<'_> {
        Asked {
            partitions,
            ..Asked::default()
        }
    }

    #[test]
    fn raw_prefer_partitions_cap_rejects_excess_duplicates_before_allocating()
    -> Result<(), Box<dyn std::error::Error>> {
        let scope: Scope = (None, true);
        let at_cap = vec![b"p1".to_vec(); MAX_RAW_PREFER_PARTITIONS];
        let parsed = preference(&asked(&at_cap), &scope, &[])?.ok_or("expected preference")?;
        assert_eq!(parsed.partitions, vec![Partition::parse(b"p1")]);

        let over_cap = vec![b"p1".to_vec(); MAX_RAW_PREFER_PARTITIONS.saturating_add(1)];
        let err = preference(&asked(&over_cap), &scope, &[])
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
