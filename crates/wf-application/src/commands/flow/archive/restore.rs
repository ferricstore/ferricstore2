//! `FLOW.ARCHIVE.RESTORE` (ADR-068, decision 15): which Flow of a pack comes back
//! to the node, and for how long.
//!
//! ```
//! use wf_application::commands::flow::archive::Command;
//! use wf_application::commands::flow::{FlowCommand, Term, parse};
//!
//! let options = Term::Map(vec![
//!     (b"id".to_vec(), Term::text("order-1")),
//!     (b"retention_ttl_ms".to_vec(), Term::Int(86_400_000)),
//! ]);
//! let asked = parse("FLOW.ARCHIVE.RESTORE", &options);
//! let Ok(FlowCommand::Archive(Command::Restore(restore))) = asked else {
//!     panic!("{asked:?}");
//! };
//! assert_eq!(restore.id, b"order-1");
//! assert_eq!(restore.retention_ttl_ms, Some(86_400_000));
//! ```

#[cfg(test)]
mod tests;

use super::super::FlowError;
use super::super::create::partition_key;
use super::super::opts::Opts;
use super::super::term::Term;
use super::read::{Span, finished, named};
use crate::authorization::Reader;

const RESTORE: &[&str] = &[
    "id",
    "partition_key",
    "from_ms",
    "to_ms",
    "retention_ttl_ms",
];

/// Brings one Flow of the archive back to the node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Restore {
    /// Its id.
    pub id: Vec<u8>,
    /// Its partition, if sent; the auto bucket of the id when absent.
    pub partition_key: Option<Vec<u8>>,
    /// When it finished.
    pub finished: Span,
    /// How long it stays from now on; as long as it did before when absent.
    pub retention_ttl_ms: Option<u64>,
    /// What the caller may touch, when it is limited (ADR-062).
    pub reader: Option<Reader>,
}

/// Reads `FLOW.ARCHIVE.RESTORE`.
///
/// # Errors
/// An option that is missing, unknown or malformed.
pub(super) fn restore(args: &Term) -> Result<Restore, FlowError> {
    let opts = Opts::new("FLOW.ARCHIVE.RESTORE", args, RESTORE)?;
    Ok(Restore {
        id: named(&opts, "id")?,
        partition_key: partition_key(&opts)?,
        finished: finished(&opts)?,
        retention_ttl_ms: opts.positive_integer("retention_ttl_ms")?,
        reader: None,
    })
}
