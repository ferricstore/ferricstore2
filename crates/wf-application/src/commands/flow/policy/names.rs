//! The names a policy set may use, in the typed and the text form.
//!
//! An unknown name is refused: ignored, it would look installed. The names
//! Flows are created with (`retention_ttl_ms`, `history_max_events`) stand
//! for the ones inside `retention`; what `retention` itself says wins.

use super::super::FlowError;
use super::super::term::Term;

type Entries = Vec<(Vec<u8>, Term)>;

/// Options of the command that are not part of the policy.
const COMMAND: [&str; 4] = ["type", "state", "expected_generation", "replace"];

/// A type's names. `mode` has its own refusal in `normalize`.
const TYPE: [&str; 9] = [
    "retry",
    "states",
    "max_active_ms",
    "max_releases",
    "archive",
    "indexed_attributes",
    "indexed_state_meta",
    "retention",
    "mode",
];

/// A state's names. The last three have their own refusal in `normalize`.
const STATE: [&str; 7] = [
    "mode",
    "retry",
    "retention",
    "governance",
    "max_active_ms",
    "max_releases",
    "archive",
];

/// Names given beside `retention`, and the ones they stand for inside it.
const RETENTION: [(&str, &str); 3] = [
    ("retention_ttl_ms", "ttl_ms"),
    ("history_max_events", "history_max_events"),
    ("history_hot_max_events", "history_hot_max_events"),
];

/// The policy part of a set's `entries`, in the names policies are stored in.
///
/// # Errors
/// Names the first option that no policy, or no state's policy, has.
pub(super) fn patch(entries: &[(Vec<u8>, Term)]) -> Result<Entries, FlowError> {
    let policy = entries
        .iter()
        .filter(|(key, _)| !COMMAND.iter().any(|name| name.as_bytes() == key))
        .cloned()
        .collect();
    let mut policy = known(policy, &TYPE)?;
    if let Some((_, Term::Map(states))) = policy.iter_mut().find(|(key, _)| key == b"states") {
        for (_, state) in states {
            // Nil removes a state; other shapes are refused by `normalize`.
            if let Term::Map(fields) = state {
                *fields = known(std::mem::take(fields), &STATE)?;
            }
        }
    }
    Ok(policy)
}

fn says_nothing(retention: &Term) -> bool {
    match retention {
        Term::Nil => true,
        Term::List(items) => items.is_empty(),
        _ => false,
    }
}

fn known(entries: Entries, names: &[&str]) -> Result<Entries, FlowError> {
    let mut policy = Entries::with_capacity(entries.len());
    let mut beside = Entries::new();
    for (key, value) in entries {
        if names.iter().any(|name| name.as_bytes() == key) {
            policy.push((key, value));
        } else if let Some((_, inside)) = RETENTION.iter().find(|(name, _)| name.as_bytes() == key)
        {
            beside.push((inside.as_bytes().to_vec(), value));
        } else {
            return Err(FlowError::rejected(format!(
                "ERR flow policy has no option {}",
                String::from_utf8_lossy(&key)
            )));
        }
    }
    if beside.is_empty() {
        return Ok(policy);
    }
    match policy.iter_mut().find(|(key, _)| key == b"retention") {
        Some((_, Term::Map(retention))) => {
            beside.retain(|(name, _)| !retention.iter().any(|(said, _)| said == name));
            retention.extend(beside);
        }
        // Neither nil nor Elixir's empty keyword list says anything.
        Some((_, retention)) if says_nothing(retention) => *retention = Term::Map(beside),
        // `normalize` refuses what is not a map.
        Some(_) => {}
        None => policy.push((b"retention".to_vec(), Term::Map(beside))),
    }
    Ok(policy)
}
