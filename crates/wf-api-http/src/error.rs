//! A request the HTTP API refuses whole (ADR-038), with the status, code
//! and fields `ferricstore-http` gives it: nothing in its batch ran. A
//! command's own failure is not one of these; it answers in its place in
//! a successful batch (`response`).

#[cfg(test)]
mod tests;

use std::fmt;

use wf_application::commands::flow::{Term, term};

/// A request refused whole.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// The body is not a JSON object.
    MalformedJson,
    /// The body is not a `MessagePack` map.
    MalformedMsgPack,
    /// The envelope has no list of commands.
    MalformedEnvelope,
    /// A `ferricstore-json-v1` marker is malformed.
    MalformedBinaryEnvelope,
    /// The command at `index` is malformed.
    MalformedCommand {
        /// Its place in the batch.
        index: usize,
    },
    /// The command at `index` needs a connection of its own.
    UnsupportedCommand {
        /// Its place in the batch.
        index: usize,
        /// Its name, in upper case.
        command: String,
    },
    /// More commands than one request may carry.
    TooManyCommands {
        /// How many it may.
        max: usize,
    },
    /// The body is past the limit.
    BodyTooLarge,
    /// The body did not arrive in time.
    RequestTimeout,
    /// No credentials, or ones that sign in no user.
    Unauthenticated,
    /// Too many sign-in attempts.
    RateLimited {
        /// How long to wait.
        retry_after_ms: u64,
    },
    /// The node cannot check a password now.
    AuthenticationUnavailable,
    /// More requests in flight than the node takes.
    ServerOverloaded,
    /// The route does not take the method.
    MethodNotAllowed {
        /// The methods it takes.
        allow: &'static str,
    },
    /// The request is not allowed from where it came.
    Forbidden {
        /// Why.
        message: &'static str,
    },
    /// No such route.
    NotFound,
    /// The answer could not be made.
    Internal,
}

impl Refusal {
    /// The HTTP status.
    #[must_use]
    pub const fn status(&self) -> u16 {
        match self {
            Self::MalformedJson
            | Self::MalformedMsgPack
            | Self::MalformedEnvelope
            | Self::MalformedBinaryEnvelope
            | Self::MalformedCommand { .. }
            | Self::UnsupportedCommand { .. } => 400,
            Self::Unauthenticated => 401,
            Self::Forbidden { .. } => 403,
            Self::NotFound => 404,
            Self::MethodNotAllowed { .. } => 405,
            Self::RequestTimeout => 408,
            Self::TooManyCommands { .. } | Self::BodyTooLarge => 413,
            Self::RateLimited { .. } => 429,
            Self::Internal => 500,
            Self::AuthenticationUnavailable | Self::ServerOverloaded => 503,
        }
    }

    /// The code under `error.code`.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::MalformedJson => "malformed_json",
            Self::MalformedMsgPack => "malformed_msgpack",
            Self::MalformedEnvelope => "malformed_envelope",
            Self::MalformedBinaryEnvelope => "malformed_binary_envelope",
            Self::MalformedCommand { .. } => "malformed_command",
            Self::UnsupportedCommand { .. } => "unsupported_command",
            Self::TooManyCommands { .. } => "too_many_commands",
            Self::BodyTooLarge => "body_too_large",
            Self::RequestTimeout => "request_timeout",
            Self::Unauthenticated => "unauthenticated",
            Self::RateLimited { .. } => "rate_limited",
            Self::AuthenticationUnavailable => "authentication_unavailable",
            Self::ServerOverloaded => "server_overloaded",
            Self::MethodNotAllowed { .. } => "method_not_allowed",
            Self::Forbidden { .. } => "forbidden",
            Self::NotFound => "not_found",
            Self::Internal => "internal_error",
        }
    }

    /// The body, before it is encoded: `{"error": {"code": ...}}` with the
    /// fields the code carries, in key order.
    #[must_use]
    pub fn body(&self) -> Term {
        let count = |count: &usize| Term::Int(i64::try_from(*count).unwrap_or(i64::MAX));
        let mut entries = vec![("code", Term::text(self.code()))];
        match self {
            Self::MalformedCommand { index } => entries.push(("index", count(index))),
            Self::UnsupportedCommand { index, command } => {
                entries.push(("command", Term::text(command)));
                entries.push(("index", count(index)));
            }
            Self::TooManyCommands { max } => entries.push(("max", count(max))),
            Self::Forbidden { message } => entries.push(("message", Term::text(message))),
            _ => {}
        }
        term::map(vec![("error", term::map(entries))])
    }

    /// The headers besides the content type: never cached, and what the
    /// status asks of the client.
    #[must_use]
    pub fn headers(&self) -> Vec<(&'static str, String)> {
        let mut headers = vec![("cache-control", "no-store".to_owned())];
        match self {
            Self::Unauthenticated => {
                headers.push(("www-authenticate", "Basic realm=\"FerricStore\"".to_owned()));
            }
            Self::RateLimited { retry_after_ms } => {
                // Whole seconds, rounded up.
                headers.push(("retry-after", retry_after_ms.div_ceil(1_000).to_string()));
            }
            Self::ServerOverloaded => headers.push(("retry-after", "1".to_owned())),
            Self::MethodNotAllowed { allow } => headers.push(("allow", (*allow).to_owned())),
            _ => {}
        }
        headers
    }
}

impl fmt::Display for Refusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.code())
    }
}

impl std::error::Error for Refusal {}
