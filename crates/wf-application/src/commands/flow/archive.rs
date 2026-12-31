//! The commands of the archive (ADR-068). `FLOW.ARCHIVE.STATUS` tells what it
//! has of finished Flows, what waits for it, and what went wrong last; the others
//! read those Flows ([`read`]), bring one back ([`restore`]) and erase one
//! ([`erase`]). Which packs there are is in the registry, a record of each
//! ([`pack`]).
//!
//! ```
//! use wf_application::commands::flow::{FlowCommand, Term, archive, parse};
//!
//! let asked = parse("FLOW.ARCHIVE.STATUS", &Term::Map(Vec::new()));
//! let status = archive::Command::Status { objects: false };
//! assert_eq!(asked, Ok(FlowCommand::Archive(status)));
//! ```

pub mod erase;
pub mod pack;
pub mod read;
pub mod restore;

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
    Status {
        /// Whether to name the objects of every pack that can be read.
        objects: bool,
    },
    /// `FLOW.ARCHIVE.GET`.
    Get(Box<read::Get>),
    /// `FLOW.ARCHIVE.LIST`.
    List(Box<read::List>),
    /// `FLOW.ARCHIVE.RESTORE`.
    Restore(Box<restore::Restore>),
    /// `FLOW.ARCHIVE.ERASE`.
    Erase(Box<erase::Erase>),
}

impl Command {
    /// Whether any member answers it: what waits, only the leader knows.
    #[must_use]
    pub const fn reads_only(&self) -> bool {
        matches!(self, Self::Get(_) | Self::List(_))
    }

    /// The one Flow it changes, its id and the partition that was sent.
    #[must_use]
    pub fn changes(&self) -> Option<(&[u8], Option<&[u8]>)> {
        match self {
            Self::Restore(restore) => Some((&restore.id, restore.partition_key.as_deref())),
            Self::Erase(erase) => Some((&erase.id, erase.partition_key.as_deref())),
            Self::Status { .. } | Self::Get(_) | Self::List(_) => None,
        }
    }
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
    /// The objects of every stored pack, by name; `None` when not asked for.
    pub objects: Option<Vec<String>>,
}

/// Whether `name` is one of these commands.
#[must_use]
pub fn is_archive(name: &str) -> bool {
    matches!(
        name,
        "FLOW.ARCHIVE.STATUS"
            | "FLOW.ARCHIVE.GET"
            | "FLOW.ARCHIVE.LIST"
            | "FLOW.ARCHIVE.RESTORE"
            | "FLOW.ARCHIVE.ERASE"
    )
}

/// Reads one of these commands.
///
/// # Errors
/// An option it does not have, or a malformed one.
pub fn parse(name: &str, args: &Term) -> Result<Command, FlowError> {
    match name {
        "FLOW.ARCHIVE.GET" => read::get(args).map(Box::new).map(Command::Get),
        "FLOW.ARCHIVE.LIST" => read::list(args).map(Box::new).map(Command::List),
        "FLOW.ARCHIVE.RESTORE" => restore::restore(args).map(Box::new).map(Command::Restore),
        "FLOW.ARCHIVE.ERASE" => erase::erase(args).map(Box::new).map(Command::Erase),
        _ => {
            let opts = Opts::new(name, args, &["objects"])?;
            let objects = opts.boolean("objects", false)?;
            Ok(Command::Status { objects })
        }
    }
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
    let mut told = vec![
        ("classes", classes),
        ("configured", Term::Bool(status.configured)),
        ("last_error", why.map_or(Term::Nil, |why| Term::text(&why))),
        ("last_error_at_ms", time(at)),
    ];
    if let Some(objects) = status.objects {
        let objects = objects.iter().map(|name| Term::text(name));
        told.push(("objects", Term::List(objects.collect())));
    }
    map(told)
}
