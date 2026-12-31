//! `FLOW.ARCHIVE.GET` and `FLOW.ARCHIVE.LIST` (ADR-068, decisions 12 and 13):
//! what finished Flows an answer is about, and which of them.
//!
//! ```
//! use wf_application::commands::flow::archive::Command;
//! use wf_application::commands::flow::{FlowCommand, Term, parse};
//!
//! let options = Term::Map(vec![(b"id".to_vec(), Term::text("order-1"))]);
//! let asked = parse("FLOW.ARCHIVE.GET", &options);
//! let Ok(FlowCommand::Archive(Command::Get(get))) = asked else {
//!     panic!("{asked:?}");
//! };
//! assert_eq!(get.id, b"order-1");
//! assert!(get.finished.has(0) && get.finished.has(u64::MAX));
//! ```

#[cfg(test)]
mod tests;

use super::super::FlowError;
use super::super::create::partition_key;
use super::super::opts::Opts;
use super::super::term::Term;
use crate::authorization::Reader;

/// Most events of a Flow's history in one answer.
pub const MOST_EVENTS: u64 = 10_000;
/// Most Flows of a list in one answer, and how many when it is not said.
pub const MOST_LISTED: u64 = 1_000;
const LISTED: u64 = 100;

/// How long a pack's name is, a UUID.
const NAME_BYTES: usize = 36;

const GET: &[&str] = &[
    "id",
    "partition_key",
    "from_ms",
    "to_ms",
    "history",
    "max_bytes",
];
const LIST: &[&str] = &[
    "type",
    "partition_key",
    "state",
    "from_ms",
    "to_ms",
    "limit",
    "cursor",
];

/// A length of time, its ends included.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Span {
    /// Its first millisecond since 1970.
    pub from: u64,
    /// Its last.
    pub to: u64,
}

impl Span {
    /// Whether `at` is in it.
    #[must_use]
    pub const fn has(&self, at: u64) -> bool {
        self.from <= at && at <= self.to
    }

    /// Whether it shares a moment with what lasts from `first` to `last`.
    #[must_use]
    pub const fn meets(&self, (first, last): (u64, u64)) -> bool {
        self.from <= last && first <= self.to
    }
}

/// Reads one Flow of the archive.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Get {
    /// Its id.
    pub id: Vec<u8>,
    /// Its partition, if sent; the auto bucket of the id when absent.
    pub partition_key: Option<Vec<u8>>,
    /// When it finished.
    pub finished: Span,
    /// How many events of its history to tell, the last ones.
    pub events: usize,
    /// The longest payload, result, error or named value to send.
    pub max_bytes: u64,
    /// What the caller may read, when it is limited (ADR-062).
    pub reader: Option<Reader>,
}

/// Where a list goes on: after so many Flows of a pack.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cursor {
    /// The pack's name.
    pub pack: String,
    /// How many of its Flows that belong to the list were told.
    pub told: usize,
}

/// Lists Flows of the archive.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct List {
    /// Their type.
    pub flow_type: Vec<u8>,
    /// Their partition; any when absent.
    pub partition_key: Option<Vec<u8>>,
    /// The state they finished in; any when absent.
    pub state: Option<Vec<u8>>,
    /// When they finished.
    pub finished: Span,
    /// How many at most.
    pub limit: usize,
    /// Where the last answer ended.
    pub after: Option<Cursor>,
}

impl Cursor {
    /// As an answer has it.
    #[must_use]
    pub fn text(&self) -> String {
        format!("{}:{}", self.pack, self.told)
    }

    /// The cursor of `text`; `None` for one no answer had.
    #[must_use]
    pub fn read(text: &[u8]) -> Option<Self> {
        let (pack, told) = std::str::from_utf8(text).ok()?.split_once(':')?;
        let named = |byte: u8| byte.is_ascii_hexdigit() || byte == b'-';
        (pack.len() == NAME_BYTES && pack.bytes().all(named)).then_some(())?;
        Some(Self {
            pack: pack.to_owned(),
            told: told.parse().ok()?,
        })
    }
}

/// The name under `key`, which has to be there.
pub(super) fn named(opts: &Opts<'_>, key: &str) -> Result<Vec<u8>, FlowError> {
    match opts.get(key) {
        Some(Term::Bin(name)) if !name.is_empty() => Ok(name.clone()),
        _ => Err(FlowError::flow(key, "must be a non-empty string")),
    }
}

pub(super) fn finished(opts: &Opts<'_>) -> Result<Span, FlowError> {
    let span = Span {
        from: opts.non_neg_integer("from_ms")?.unwrap_or(0),
        to: opts.non_neg_integer("to_ms")?.unwrap_or(u64::MAX),
    };
    if span.from > span.to {
        return Err(FlowError::flow("from_ms", "must be <= to_ms"));
    }
    Ok(span)
}

/// `count` as it was sent under `key`, up to `most`.
fn up_to(key: &str, count: u64, most: u64) -> Result<usize, FlowError> {
    if count > most {
        return Err(FlowError::flow(key, &format!("exceeds maximum {most}")));
    }
    Ok(usize::try_from(count).unwrap_or(usize::MAX))
}

/// Reads `FLOW.ARCHIVE.GET`.
///
/// # Errors
/// An option that is missing, unknown or malformed.
pub(super) fn get(args: &Term) -> Result<Get, FlowError> {
    let opts = Opts::new("FLOW.ARCHIVE.GET", args, GET)?;
    let events = opts.non_neg_integer("history")?.unwrap_or(0);
    Ok(Get {
        id: named(&opts, "id")?,
        partition_key: partition_key(&opts)?,
        finished: finished(&opts)?,
        events: up_to("history", events, MOST_EVENTS)?,
        max_bytes: opts.non_neg_integer("max_bytes")?.unwrap_or(u64::MAX),
        reader: None,
    })
}

/// Reads `FLOW.ARCHIVE.LIST`.
///
/// # Errors
/// An option that is missing, unknown or malformed.
pub(super) fn list(args: &Term) -> Result<List, FlowError> {
    let opts = Opts::new("FLOW.ARCHIVE.LIST", args, LIST)?;
    let limit = opts.positive_integer("limit")?.unwrap_or(LISTED);
    let after =
        match opts.binary_or_nil("cursor")? {
            None => None,
            Some(text) => Some(Cursor::read(&text).ok_or_else(|| {
                FlowError::flow("cursor", "is not one that FLOW.ARCHIVE.LIST gave")
            })?),
        };
    Ok(List {
        flow_type: named(&opts, "type")?,
        partition_key: partition_key(&opts)?,
        state: opts.binary_or_nil("state")?,
        finished: finished(&opts)?,
        limit: up_to("limit", limit, MOST_LISTED)?,
        after,
    })
}
