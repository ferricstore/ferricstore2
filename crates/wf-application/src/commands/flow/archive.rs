//! `FLOW.ARCHIVE.STATUS` (ADR-068): what the archive has of finished Flows,
//! what waits for it, and what went wrong last. Which packs there are is in
//! the registry, a record of each ([`pack`]).
//!
//! ```
//! use wf_application::commands::flow::{FlowCommand, Term, archive, parse};
//!
//! let asked = parse("FLOW.ARCHIVE.STATUS", &Term::Map(Vec::new()));
//! assert_eq!(asked, Ok(FlowCommand::Archive(archive::Command::Status)));
//! ```

pub mod pack;

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use super::FlowError;
use super::opts::Opts;
use super::term::{Term, map};
use pack::Totals;

/// One command of the archive.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    /// `FLOW.ARCHIVE.STATUS`.
    Status,
}

/// What waits for the archive in one class.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Waiting {
    /// How many Flows.
    pub flows: u64,
    /// What those on disk take there.
    pub bytes: u64,
    /// When the retention of the first ended; `None` when none waits.
    pub since: Option<u64>,
}

/// One class of the archive.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Class {
    /// What is in its packs.
    pub kept: Totals,
    /// What waits.
    pub waiting: Waiting,
    /// How many of those that wait could not be read when their turn came.
    pub unreadable: u64,
}

/// How the archive stands.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Status {
    /// Whether the node that answers has a store.
    pub configured: bool,
    /// Every class it has, or that has packs or Flows that wait.
    pub classes: BTreeMap<String, Class>,
    /// What went wrong in the last try, and when; `None` since one went well.
    pub failed: Option<(u64, String)>,
}

/// Whether `name` is one of these commands.
#[must_use]
pub fn is_archive(name: &str) -> bool {
    name == "FLOW.ARCHIVE.STATUS"
}

/// Reads one of these commands.
///
/// # Errors
/// An option it does not have.
pub fn parse(name: &str, args: &Term) -> Result<Command, FlowError> {
    Opts::new(name, args, &[])?;
    Ok(Command::Status)
}

fn time(ms: Option<u64>) -> Term {
    ms.map_or(Term::Nil, Term::int)
}

/// The answer to `FLOW.ARCHIVE.STATUS`.
#[must_use]
pub fn told(status: Status) -> Term {
    let classes = status.classes.into_iter().map(|(name, class)| {
        let Class {
            kept,
            waiting,
            unreadable,
        } = class;
        map(vec![
            ("begun", Term::int(kept.begun)),
            ("bytes", Term::int(kept.bytes)),
            ("class", Term::text(&name)),
            (
                "finished_from_ms",
                time(kept.finished_ms.map(|ends| ends.0)),
            ),
            ("finished_to_ms", time(kept.finished_ms.map(|ends| ends.1))),
            ("flows", Term::int(kept.flows)),
            ("packs", Term::int(kept.packs)),
            ("raw_bytes", Term::int(kept.raw_bytes)),
            ("unreadable", Term::int(unreadable)),
            ("waiting", Term::int(waiting.flows)),
            ("waiting_bytes", Term::int(waiting.bytes)),
            ("waiting_since_ms", time(waiting.since)),
        ])
    });
    let classes = Term::List(classes.collect());
    let (at, why) = status.failed.unzip();
    map(vec![
        ("classes", classes),
        ("configured", Term::Bool(status.configured)),
        ("last_error", why.map_or(Term::Nil, |why| Term::text(&why))),
        ("last_error_at_ms", time(at)),
    ])
}
