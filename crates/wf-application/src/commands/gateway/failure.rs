//! A failed command's answer (ADR-038): the status the native port sends
//! for it and its error map, as a term. A query failure's map is its
//! diagnostic, a governance refusal's its own fields, a malformed request's
//! is `bad_request`, an overload's the retryable `busy` (ADR-017) and a
//! non-leader's `reroute` (ADR-018); any other error is the `ERR ...` map.
//! The native port writes the same maps straight to bytes; its tests hold
//! the two together.

use crate::commands::flow::{Term, term};
use crate::commands::queue::ServiceError;

#[cfg(test)]
mod tests;

/// How long a busy refusal asks clients to wait, as Elixir does.
const BUSY_RETRY_AFTER_MS: i64 = 100;

/// The native status of a failed command, by Elixir's names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    /// A command error.
    Error,
    /// Authentication required or refused (ADR-030).
    Auth,
    /// The user may not run the command (ADR-030).
    NoPerm,
    /// Overload: nothing ran and the client may retry (ADR-017).
    Busy,
    /// Not led here: nothing ran (ADR-018).
    Reroute,
    /// A malformed request.
    BadRequest,
}

impl Status {
    /// The status number in a native reply.
    #[must_use]
    pub const fn code(self) -> u16 {
        match self {
            Self::Error => 1,
            Self::Auth => 2,
            Self::NoPerm => 3,
            Self::Busy => 4,
            Self::Reroute => 5,
            Self::BadRequest => 6,
        }
    }

    /// Elixir's name for the status.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::Auth => "auth",
            Self::NoPerm => "noperm",
            Self::Busy => "busy",
            Self::Reroute => "reroute",
            Self::BadRequest => "bad_request",
        }
    }
}

/// A failed command's status and error map.
#[derive(Clone, Debug, PartialEq)]
pub struct Failure {
    /// The native status.
    pub status: Status,
    /// The error map: `code` and `message`, the retry fields, and what the
    /// failure adds.
    pub details: Term,
}

fn refusal(status: Status, code: &str, message: &str, retry_after_ms: i64, retry: bool) -> Failure {
    Failure {
        status,
        details: term::map(vec![
            ("code", Term::text(code)),
            ("message", Term::text(message)),
            ("retry_after_ms", Term::Int(retry_after_ms)),
            ("retryable", Term::Bool(retry)),
            ("safe_to_retry", Term::Bool(retry)),
        ]),
    }
}

/// How `error` answers.
#[must_use]
pub fn of(error: &ServiceError) -> Failure {
    match error {
        ServiceError::Query(failure) => Failure {
            status: Status::BadRequest,
            details: failure.payload(),
        },
        ServiceError::Governance(denial) => Failure {
            status: Status::Error,
            details: denial.payload(),
        },
        ServiceError::NoAuth(message) => refusal(Status::Auth, "error", message, 0, false),
        ServiceError::NoPerm(message) => refusal(Status::NoPerm, "error", message, 0, false),
        ServiceError::BadRequest(message) => {
            refusal(Status::BadRequest, "bad_request", message, 0, false)
        }
        ServiceError::Busy => refusal(
            Status::Busy,
            "busy",
            &error.to_string(),
            BUSY_RETRY_AFTER_MS,
            true,
        ),
        ServiceError::Reroute => Failure {
            status: Status::Reroute,
            details: term::map(vec![
                ("code", Term::text("reroute")),
                ("message", Term::Bin(error.to_string().into_bytes())),
                ("reason", Term::text("not_leader")),
                ("retry_after_ms", Term::Int(0)),
                ("retryable", Term::Bool(true)),
                ("safe_to_retry", Term::Bool(true)),
            ]),
        },
        other => refusal(Status::Error, "error", &other.to_string(), 0, false),
    }
}
