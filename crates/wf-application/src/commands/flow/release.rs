//! What `FLOW.RELEASE` asks (ADR-048), read as any other mutation of a Flow:
//! its lease and fence, when the Flow is due and why it is handed back.

use super::FlowError;
use super::mutate::Change;
use super::opts::Opts;
use super::term::Term;

/// Reads the release `opts` ask for.
pub(super) fn change(opts: &Opts<'_>) -> Result<Change, FlowError> {
    Ok(Change::Release {
        run_at_ms: opts.non_neg_integer("run_at_ms")?,
        reason: reason(opts.get("reason"))?,
    })
}

/// Why, for the history: a short text.
fn reason(reason: Option<&Term>) -> Result<Option<Vec<u8>>, FlowError> {
    match reason {
        None | Some(Term::Nil) => Ok(None),
        Some(Term::Bin(reason)) if (1..=64).contains(&reason.len()) => Ok(Some(reason.clone())),
        Some(_) => Err(FlowError::flow(
            "reason",
            "must be a string of 1 to 64 bytes",
        )),
    }
}
