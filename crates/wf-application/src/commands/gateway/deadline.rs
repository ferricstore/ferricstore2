//! A request's `deadline_ms`, as Elixir's `check_deadline`: a time on the
//! server's clock after which the request must not run. Zero, or a time not
//! yet passed, runs it; a passed time refuses it before it runs; anything
//! but a non-negative integer is a bad request. The option is taken off
//! before the command reads its options. The clock is the caller's: it is
//! read only when a positive deadline is present.

use crate::commands::flow::Term;
use crate::commands::queue::ServiceError;

#[cfg(test)]
mod tests;

const FIELD: &[u8] = b"deadline_ms";

/// Why a request's deadline refuses it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Late {
    /// The deadline passed before the request ran.
    Exceeded,
    /// The deadline is not a non-negative integer.
    Invalid,
}

impl Late {
    /// Elixir's refusal text.
    #[must_use]
    pub const fn message(self) -> &'static str {
        match self {
            Self::Exceeded => "ERR native request deadline exceeded",
            Self::Invalid => "ERR native request deadline must be a non-negative integer",
        }
    }

    /// Elixir's code for the refusal of a request sent on its own.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::Exceeded => "deadline_exceeded",
            Self::Invalid => "invalid_deadline",
        }
    }

    /// The refusal as a service error, for a command among others: a
    /// malformed deadline is a bad request.
    #[must_use]
    pub fn error(self) -> ServiceError {
        match self {
            Self::Exceeded => ServiceError::rejected(self.message().to_owned()),
            Self::Invalid => ServiceError::BadRequest(self.message().to_owned()),
        }
    }
}

/// What `deadline` says at the time `now` gives: it passed when it is
/// before that time.
fn judge(deadline: &Term, now: impl FnOnce() -> i64) -> Result<(), Late> {
    match deadline {
        Term::Int(0) => Ok(()),
        Term::Int(deadline) if *deadline > 0 => {
            if *deadline < now() {
                Err(Late::Exceeded)
            } else {
                Ok(())
            }
        }
        _ => Err(Late::Invalid),
    }
}

/// Checks the deadline `args` carry, if any, against the time `now` gives.
///
/// # Errors
/// A deadline that passed, or one that is not a non-negative integer.
pub fn check(args: &Term, now: impl FnOnce() -> i64) -> Result<(), Late> {
    let Term::Map(entries) = args else {
        return Ok(());
    };
    match entries.iter().find(|(key, _)| key.as_slice() == FIELD) {
        None => Ok(()),
        Some((_, deadline)) => judge(deadline, now),
    }
}

/// Checks the deadline `args` carry and takes it off them.
///
/// # Errors
/// As [`check`].
pub fn admit(mut args: Term, now: impl FnOnce() -> i64) -> Result<Term, Late> {
    let Term::Map(entries) = &mut args else {
        return Ok(args);
    };
    let Some((_, deadline)) = entries.iter().find(|(key, _)| key.as_slice() == FIELD) else {
        return Ok(args);
    };
    judge(deadline, now)?;
    entries.retain(|(key, _)| key.as_slice() != FIELD);
    Ok(args)
}
