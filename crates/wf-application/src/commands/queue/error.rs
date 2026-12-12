//! Error types returned by [`super::QueueService`] and flow commands.

use std::fmt;

use wf_domain::value::DomainError;

/// One item's outcome; the error renders as the Elixir reply text.
pub type ItemOutcome = Result<(), ServiceError>;

/// Why an item or a whole request failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ServiceError {
    /// A domain rule refused it.
    Domain(DomainError),
    /// The Flow id is empty or longer than [`super::MAX_FLOW_ID_BYTES`].
    InvalidId,
    /// The node could not make the decision durable or is shutting down.
    Unavailable,
    /// Too many claims are already waiting for Flows.
    TooManyWaiting,
    /// The shards the request needs have too much work waiting (ADR-017);
    /// nothing of the request ran, so it is safe to retry.
    Busy,
    /// This member does not lead the request's slot (ADR-018); nothing ran,
    /// and the client should refresh its routes and retry.
    Reroute,
    /// Refused with the Elixir server's reply text.
    Rejected(String),
    /// A malformed request, which Elixir answers with status `bad_request`.
    BadRequest(String),
    /// A failed Flow query, with its diagnostic (ADR-014 step 12).
    Query(Box<super::super::flow::query::Failure>),
    /// A structured governance refusal (ADR-014 step 14).
    Governance(Box<super::super::flow::effect::denial::Denial>),
    /// The connection must authenticate first (`NOAUTH`), or its
    /// credentials were refused (`WRONGPASS`), with Elixir's text (ADR-030).
    NoAuth(String),
    /// The user may not run the command (`NOPERM`), with Elixir's text.
    NoPerm(String),
}

impl ServiceError {
    /// A refusal with this reply text.
    #[must_use]
    pub const fn rejected(text: String) -> Self {
        Self::Rejected(text)
    }

    /// `ERR flow <key> <problem>`.
    #[must_use]
    pub fn flow(key: &str, problem: &str) -> Self {
        Self::Rejected(format!("ERR flow {key} {problem}"))
    }
}

impl fmt::Display for ServiceError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Domain(error) => error.fmt(formatter),
            Self::InvalidId => formatter.write_str("ERR flow id must be 1 to 256 bytes"),
            Self::Unavailable => formatter.write_str("ERR flow store unavailable"),
            Self::TooManyWaiting => {
                formatter.write_str("ERR too many blocked FLOW.CLAIM_DUE requests are waiting")
            }
            Self::Busy => formatter.write_str("BUSY flow shards are overloaded, retry later"),
            Self::Reroute => {
                formatter.write_str("REROUTE this member does not lead the slot; refresh SHARDS")
            }
            Self::Rejected(text)
            | Self::BadRequest(text)
            | Self::NoAuth(text)
            | Self::NoPerm(text) => formatter.write_str(text),
            Self::Query(failure) => formatter.write_str(failure.message()),
            Self::Governance(denial) => {
                formatter.write_str(&String::from_utf8_lossy(denial.message()))
            }
        }
    }
}

impl std::error::Error for ServiceError {}
