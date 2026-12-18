//! A failed command's error object (ADR-038): the error map the native
//! port sends for it, bounded as `ferricstore-http`'s `CommandError`
//! bounds it. `code` and `message` always; `detail`, `hint`, `position`,
//! `context`, `retryable`, `safe_to_retry` and `retry_after_ms` when the
//! map holds them within bounds; nothing else. Keys go out in order.

#[cfg(test)]
mod tests;

use wf_application::commands::flow::{Term, term};
use wf_application::commands::gateway::failure::{Failure, Status};

/// The longest `code`, and the longest key of a `context`.
const MAX_NAME_BYTES: usize = 128;
/// The longest text: `message`, `detail`, `hint` and a `context`'s strings.
const MAX_TEXT_BYTES: usize = 1_024;
/// The most entries of a `context` and of each map in it.
const MAX_CONTEXT_ENTRIES: usize = 16;
/// The most items of a list in a `context`.
const MAX_CONTEXT_LIST_ITEMS: usize = 32;
/// How deep a `context` nests.
const MAX_CONTEXT_DEPTH: usize = 6;
/// The most values a `context` holds in all.
const MAX_CONTEXT_NODES: usize = 512;

/// The message of an error that gives none.
const NO_MESSAGE: &str = "FerricStore command failed";

/// `bytes` when they are text of at most `max` bytes.
fn bounded(bytes: &[u8], max: usize) -> Option<&str> {
    std::str::from_utf8(bytes)
        .ok()
        .filter(|text| text.len() <= max)
}

/// The text field `name` of `details`, when within bounds.
fn text<'a>(details: &'a Term, name: &str) -> Option<&'a str> {
    match details.get(name.as_bytes()) {
        Some(Term::Bin(bytes)) => bounded(bytes, MAX_TEXT_BYTES),
        _ => None,
    }
}

/// A message: text, cut at the bound.
fn message(details: &Term) -> String {
    let Some(Term::Bin(bytes)) = details.get(b"message") else {
        return NO_MESSAGE.to_owned();
    };
    let text = String::from_utf8_lossy(bytes);
    let end = text.floor_char_boundary(MAX_TEXT_BYTES);
    text.get(..end).unwrap_or_default().to_owned()
}

/// Whether `position` is exactly a `byte`, a `line` and a `column`, each
/// above zero.
fn is_position(position: &Term) -> bool {
    let Term::Map(entries) = position else {
        return false;
    };
    let positive = |name: &[u8]| matches!(position.get(name), Some(Term::Int(value)) if *value > 0);
    entries.len() == 3 && positive(b"byte") && positive(b"line") && positive(b"column")
}

/// Whether `value` fits a `context` `depth` levels down with `nodes`
/// values left to hold, which it counts down.
fn fits(value: &Term, depth: usize, nodes: &mut usize) -> bool {
    let Some(left) = nodes.checked_sub(1) else {
        return false;
    };
    *nodes = left;
    match value {
        Term::Nil | Term::Bool(_) | Term::Int(_) => true,
        Term::Bin(bytes) => bounded(bytes, MAX_TEXT_BYTES).is_some(),
        Term::Float(_) => false,
        Term::List(items) => depth.checked_sub(1).is_some_and(|inner| {
            items.len() <= MAX_CONTEXT_LIST_ITEMS
                && items.iter().all(|item| fits(item, inner, nodes))
        }),
        Term::Map(entries) => depth.checked_sub(1).is_some_and(|inner| {
            entries.len() <= MAX_CONTEXT_ENTRIES
                && entries.iter().all(|(key, entry)| {
                    !key.is_empty()
                        && bounded(key, MAX_NAME_BYTES).is_some()
                        && fits(entry, inner, nodes)
                })
        }),
    }
}

/// Whether `context` is a map with entries, bounded in size and depth.
fn is_context(context: &Term) -> bool {
    let mut nodes = MAX_CONTEXT_NODES;
    matches!(context, Term::Map(entries) if !entries.is_empty())
        && fits(context, MAX_CONTEXT_DEPTH, &mut nodes)
}

/// The error object of `failure`.
pub(super) fn normalized(failure: &Failure) -> Term {
    let details = &failure.details;
    let named = match details.get(b"code") {
        Some(Term::Bin(code)) => bounded(code, MAX_NAME_BYTES),
        _ => None,
    };
    // A sign-in or permission refusal carries the native port's generic
    // code; its status names it, as `ferricstore-http` names it.
    let by_status = matches!(failure.status, Status::Auth | Status::NoPerm);
    let code = match named {
        Some(code) if !(by_status && code == "error") => code,
        _ => failure.status.name(),
    };
    let mut entries = vec![
        ("code", Term::text(code)),
        ("message", Term::Bin(message(details).into_bytes())),
    ];
    for name in ["detail", "hint"] {
        if let Some(value) = text(details, name) {
            entries.push((name, Term::text(value)));
        }
    }
    for (name, kept) in [
        ("position", is_position as fn(&Term) -> bool),
        ("context", is_context),
        ("retryable", |value| matches!(value, Term::Bool(_))),
        ("safe_to_retry", |value| matches!(value, Term::Bool(_))),
        (
            "retry_after_ms",
            |value| matches!(value, Term::Int(wait) if *wait >= 0),
        ),
    ] {
        if let Some(value) = details.get(name.as_bytes()).filter(|value| kept(value)) {
            entries.push((name, value.clone()));
        }
    }
    entries.sort_by_key(|(name, _)| *name);
    term::map(entries)
}
