//! Claims, reclaims, completions and failures made in the record itself
//! (ADR-015): the node's queue path changes a Flow's own record instead of
//! a copy, and builds no history entry it would drop. The decision is the
//! reducer's: the same checks, then the same change, which [`super::reduce`]
//! makes in a copy.

#[cfg(test)]
mod tests;

use crate::history::EventKind;

use super::create_claim::{Claiming, claim_change, claim_check};
use super::lifecycle::{Ending, terminal_change, terminal_check};
use super::plan::mark_event;
use super::{CommittedCommand, DomainError, Operation, Outcome, WorkflowRecord, preflight};

/// What a command decided against a record makes of it in place.
#[derive(Debug)]
pub enum InPlaceDecision {
    /// The command is not one made in place: decide it with
    /// [`super::reduce`].
    Elsewhere,
    /// Nothing changes; the decision's outcome.
    Keep(Outcome),
    /// The record changes: [`InPlaceChange::apply`] makes the change.
    Change(InPlaceChange),
}

/// A change decided against a record, not yet made.
#[derive(Debug)]
pub struct InPlaceChange(Change);

#[derive(Debug)]
enum Change {
    Claim(Claiming),
    End(&'static [u8], u64),
}

/// Decides `command` against `record` as [`super::reduce`] would, without
/// changing it: a claim, reclaim, completion or failure is checked here
/// and made by [`InPlaceChange::apply`]; any other command is left to
/// `reduce`.
///
/// # Errors
/// The refusal `reduce` returns for the same record and command.
pub fn decide_in_place(
    record: &WorkflowRecord,
    command: &CommittedCommand,
) -> Result<InPlaceDecision, DomainError> {
    let decided = match &command.operation {
        Operation::Claim(claim) | Operation::Reclaim(claim) => {
            preflight(Some(record), command)?;
            let reclaim = matches!(command.operation, Operation::Reclaim(_));
            claim_check(record, command, claim, reclaim)?
                .map_or(InPlaceDecision::Keep(Outcome::NotEligible), |claiming| {
                    InPlaceDecision::Change(InPlaceChange(Change::Claim(claiming)))
                })
        }
        Operation::Complete(terminal) | Operation::Fail(terminal) => {
            preflight(Some(record), command)?;
            match terminal_check(record, terminal, ending_kind(&command.operation))? {
                Ending::Keep(outcome) => InPlaceDecision::Keep(outcome),
                Ending::Change { state, version } => {
                    InPlaceDecision::Change(InPlaceChange(Change::End(state, version)))
                }
            }
        }
        _ => InPlaceDecision::Elsewhere,
    };
    Ok(decided)
}

const fn ending_kind(operation: &Operation) -> EventKind {
    if matches!(operation, Operation::Fail(_)) {
        EventKind::Failed
    } else {
        EventKind::Completed
    }
}

impl InPlaceChange {
    /// Makes the change in `record`, the record it was decided against,
    /// for `command`, the command it was decided for.
    pub fn apply(self, record: &mut WorkflowRecord, command: &CommittedCommand) {
        match (self.0, &command.operation) {
            (Change::Claim(claiming), Operation::Claim(claim)) => {
                claim_change(record, command, (claim, false), claiming);
                mark_event(record, EventKind::Claimed);
            }
            (Change::Claim(claiming), Operation::Reclaim(claim)) => {
                claim_change(record, command, (claim, true), claiming);
                mark_event(record, EventKind::Claimed);
            }
            (
                Change::End(state, version),
                Operation::Complete(terminal) | Operation::Fail(terminal),
            ) => {
                let kind = ending_kind(&command.operation);
                terminal_change(record, command, (terminal, kind), (state, version));
                mark_event(record, kind);
            }
            // Not the command it was decided for: nothing to make.
            _ => {}
        }
    }
}
