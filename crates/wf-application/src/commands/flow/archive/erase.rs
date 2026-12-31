//! `FLOW.ARCHIVE.ERASE` (ADR-068, decision 16): which Flow is taken out of every
//! pack, and what is told when that is done.
//!
//! ```
//! use wf_application::commands::flow::archive::Command;
//! use wf_application::commands::flow::{FlowCommand, Term, parse};
//!
//! let options = Term::Map(vec![(b"id".to_vec(), Term::text("order-1"))]);
//! let asked = parse("FLOW.ARCHIVE.ERASE", &options);
//! let Ok(FlowCommand::Archive(Command::Erase(erase))) = asked else {
//!     panic!("{asked:?}");
//! };
//! assert_eq!(erase.id, b"order-1");
//! assert!(erase.finished.has(0) && erase.finished.has(u64::MAX));
//! ```

#[cfg(test)]
mod tests;

use super::super::FlowError;
use super::super::create::partition_key;
use super::super::opts::Opts;
use super::super::term::{Term, map};
use super::read::{Span, finished, named};

const ERASE: &[&str] = &["id", "partition_key", "from_ms", "to_ms"];

/// Takes a Flow out of every pack of the archive.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Erase {
    /// Its id.
    pub id: Vec<u8>,
    /// Its partition, if sent; the auto bucket of the id when absent.
    pub partition_key: Option<Vec<u8>>,
    /// When it finished: every run of the id when it is not said.
    pub finished: Span,
}

/// What the node still has of the id.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OnNode {
    /// A Flow that finished: it stays until its retention ends, and is not
    /// archived then.
    Finished,
    /// One that runs: it is archived when it ends.
    Running,
}

/// What was erased.
///
/// ```
/// use wf_application::commands::flow::archive::erase::{Erased, OnNode};
///
/// let none = Erased::default();
/// assert_eq!((none.flows, none.packs, none.node), (0, 0, None));
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Erased {
    /// How many Flows; more than one when the id was used again.
    pub flows: u64,
    /// How many packs had them.
    pub packs: u64,
    /// Whether the node has one of the id.
    pub node: Option<OnNode>,
}

impl Erased {
    /// The answer.
    ///
    /// ```
    /// use wf_application::commands::flow::archive::erase::Erased;
    /// use wf_application::commands::flow::Term;
    ///
    /// let Term::Map(told) = Erased::default().told() else {
    ///     panic!("no map");
    /// };
    /// assert_eq!(told.first(), Some(&(b"flows".to_vec(), Term::Int(0))));
    /// ```
    #[must_use]
    pub fn told(self) -> Term {
        let node = match self.node {
            None => Term::Nil,
            Some(OnNode::Finished) => Term::text("finished"),
            Some(OnNode::Running) => Term::text("running"),
        };
        map(vec![
            ("flows", Term::int(self.flows)),
            ("node", node),
            ("packs", Term::int(self.packs)),
        ])
    }
}

/// Reads `FLOW.ARCHIVE.ERASE`. It takes no option of another command, which
/// others pass over: somebody who says a state means only those of that state.
///
/// # Errors
/// An option that is missing, unknown or malformed.
pub(super) fn erase(args: &Term) -> Result<Erase, FlowError> {
    let opts = Opts::new("FLOW.ARCHIVE.ERASE", args, ERASE)?;
    let mut given = opts.entries().iter();
    if let Some((other, _)) =
        given.find(|(key, _)| !ERASE.iter().any(|name| name.as_bytes() == key))
    {
        return Err(FlowError::rejected(format!(
            "ERR FLOW.ARCHIVE.ERASE has no option {}",
            String::from_utf8_lossy(other)
        )));
    }
    Ok(Erase {
        id: named(&opts, "id")?,
        partition_key: partition_key(&opts)?,
        finished: finished(&opts)?,
    })
}
