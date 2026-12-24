//! Why a Flow query failed, as `Ferricstore.Flow.Query.Error` and
//! `ErrorDiagnostic` report it: a code, an `ERR ...` message, a wire status,
//! a zero-echo detail, hint and context, and for positioned parser failures
//! the 1-based line, column and byte.

mod cause;
mod diagnostic;

pub(crate) use cause::Cause;

use super::super::term::{Term, map};

/// A query failure's reason.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    /// `duplicate_projection_field`.
    DuplicateProjectionField,
    /// `invalid_parameters`.
    InvalidParameters,
    /// `invalid_parameter_type`.
    InvalidParameterType,
    /// `invalid_syntax`; also Elixir's answer to reasons it has no code for.
    InvalidSyntax,
    /// `missing_parameter`.
    MissingParameter,
    /// `query_cursor_expired`.
    QueryCursorExpired,
    /// `query_cursor_invalid`.
    QueryCursorInvalid,
    /// `query_cursor_too_large`.
    QueryCursorTooLarge,
    /// `query_projection_limit_exceeded`.
    QueryProjectionLimitExceeded,
    /// `query_too_large`.
    QueryTooLarge,
    /// `query_value_too_large`.
    QueryValueTooLarge,
    /// `unexpected_parameter`.
    UnexpectedParameter,
    /// `unsupported_field`.
    UnsupportedField,
    /// `unsupported_query_shape`.
    UnsupportedQueryShape,
    /// `unsupported_query_version`.
    UnsupportedQueryVersion,
    /// `unsupported_source`.
    UnsupportedSource,
}

impl Reason {
    /// All sixteen FQL1 failure reasons.
    pub const ALL: [Self; 16] = [
        Self::DuplicateProjectionField,
        Self::InvalidParameters,
        Self::InvalidParameterType,
        Self::InvalidSyntax,
        Self::MissingParameter,
        Self::QueryCursorExpired,
        Self::QueryCursorInvalid,
        Self::QueryCursorTooLarge,
        Self::QueryProjectionLimitExceeded,
        Self::QueryTooLarge,
        Self::QueryValueTooLarge,
        Self::UnexpectedParameter,
        Self::UnsupportedField,
        Self::UnsupportedQueryShape,
        Self::UnsupportedQueryVersion,
        Self::UnsupportedSource,
    ];

    /// The stable wire error code.
    #[must_use]
    pub const fn code(self) -> &'static str {
        self.code_and_message().0
    }

    /// The wire code and message.
    #[must_use]
    pub const fn code_and_message(self) -> (&'static str, &'static str) {
        match self {
            Self::DuplicateProjectionField => (
                "duplicate_projection_field",
                "ERR FQL1 return projection contains a duplicate field",
            ),
            Self::InvalidParameters => (
                "invalid_parameters",
                "ERR FQL1 parameters must be an object",
            ),
            Self::InvalidParameterType => (
                "invalid_parameter_type",
                "ERR FQL1 parameter has an invalid type",
            ),
            Self::InvalidSyntax => ("invalid_syntax", "ERR FQL1 invalid syntax"),
            Self::MissingParameter => ("missing_parameter", "ERR FQL1 parameter is missing"),
            Self::QueryCursorExpired => ("query_cursor_expired", "ERR Flow query cursor expired"),
            Self::QueryCursorInvalid => {
                ("query_cursor_invalid", "ERR Flow query cursor is invalid")
            }
            Self::QueryCursorTooLarge => (
                "query_cursor_too_large",
                "ERR Flow query cursor exceeds the byte limit",
            ),
            Self::QueryProjectionLimitExceeded => (
                "query_projection_limit_exceeded",
                "ERR FQL1 return projection exceeds the field limit",
            ),
            Self::QueryTooLarge => ("query_too_large", "ERR FQL1 query exceeds the byte limit"),
            Self::QueryValueTooLarge => (
                "query_value_too_large",
                "ERR FQL1 value exceeds the byte limit",
            ),
            Self::UnexpectedParameter => (
                "unexpected_parameter",
                "ERR FQL1 received an unexpected parameter",
            ),
            Self::UnsupportedField => ("unsupported_field", "ERR FQL1 field is not supported"),
            Self::UnsupportedQueryShape => (
                "unsupported_query_shape",
                "ERR FQL1 query shape is not supported",
            ),
            Self::UnsupportedQueryVersion => {
                ("unsupported_query_version", "ERR unsupported FQL version")
            }
            Self::UnsupportedSource => ("unsupported_source", "ERR FQL1 source is not supported"),
        }
    }

    /// Whether this reason reports a 1-based source `position` when available.
    #[must_use]
    pub const fn reports_position(self) -> bool {
        matches!(
            self,
            Self::InvalidSyntax
                | Self::UnsupportedField
                | Self::UnsupportedSource
                | Self::UnsupportedQueryShape
                | Self::QueryCursorInvalid
                | Self::DuplicateProjectionField
                | Self::QueryProjectionLimitExceeded
        )
    }
}

/// Where in the query text a failure was found, 1-based.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Position {
    /// Byte offset.
    pub byte: usize,
    /// Line.
    pub line: usize,
    /// Column, in characters.
    pub column: usize,
}

impl Position {
    /// The position of 1-based `byte` in `query`, counting UTF-8
    /// characters for the column as `ErrorDiagnostic.source_position/2`.
    #[must_use]
    pub fn of(query: &[u8], byte: usize) -> Option<Self> {
        if byte == 0 || byte > query.len().saturating_add(1) {
            return None;
        }
        let (mut line, mut column) = (1_usize, 1_usize);
        let mut remaining = byte.saturating_sub(1);
        let mut rest = query;
        while remaining > 0 {
            let Some(&lead) = rest.first() else {
                break;
            };
            if lead == b'\n' {
                line = line.saturating_add(1);
                column = 1;
                rest = rest.get(1..).unwrap_or_default();
                remaining = remaining.saturating_sub(1);
                continue;
            }
            // A valid UTF-8 character is one column; a stray byte is too.
            let width = (1..=4)
                .find(|width| {
                    rest.get(..*width)
                        .is_some_and(|chunk| std::str::from_utf8(chunk).is_ok())
                })
                .unwrap_or(1);
            if width > remaining {
                // The byte falls inside a character: count its bytes.
                return Some(Self {
                    byte,
                    line,
                    column: column.saturating_add(remaining),
                });
            }
            column = column.saturating_add(1);
            rest = rest.get(width..).unwrap_or_default();
            remaining = remaining.saturating_sub(width);
        }
        Some(Self { byte, line, column })
    }
}

/// A failed query.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    /// Why.
    pub reason: Reason,
    /// Where, for a parser failure.
    pub position: Option<Position>,
    /// Specific diagnostic cause, when known.
    pub(crate) cause: Option<Cause>,
}

impl Failure {
    /// A failure with no position or specific cause.
    #[must_use]
    pub const fn new(reason: Reason) -> Self {
        Self {
            reason,
            position: None,
            cause: None,
        }
    }

    /// A failure indicating a history event cursor no longer resolves to an event.
    #[must_use]
    pub const fn event_cursor_not_found() -> Self {
        Self::with_cause(Reason::QueryCursorInvalid, Cause::EventCursorNotFound)
    }

    pub(crate) const fn with_cause(reason: Reason, cause: Cause) -> Self {
        Self {
            reason,
            position: None,
            cause: Some(cause),
        }
    }

    pub(crate) const fn at(reason: Reason, position: Option<Position>, cause: Cause) -> Self {
        Self {
            reason,
            position,
            cause: Some(cause),
        }
    }

    pub(crate) const fn cursor_malformed() -> Self {
        Self::with_cause(Reason::QueryCursorInvalid, Cause::CursorMalformed)
    }

    /// The wire status: Elixir answers every query failure this server
    /// raises as a bad request.
    #[must_use]
    pub const fn status(&self) -> u16 {
        6
    }

    /// The `ERR ...` message.
    #[must_use]
    pub const fn message(&self) -> &'static str {
        self.reason.code_and_message().1
    }

    /// The error map Elixir replies with, including zero-echo `detail`, `hint`,
    /// optional `context`, and `position` for positioned parser reasons.
    #[must_use]
    pub fn payload(&self) -> Term {
        let (code, message) = self.reason.code_and_message();
        let (detail, hint, context) = diagnostic::render(self.reason, self.cause.as_ref());
        let mut entries = Vec::new();
        entries.extend(context.map(|context| ("context", context)));
        entries.push(("detail", Term::Bin(detail.into_bytes())));
        entries.push(("hint", Term::Bin(hint.into_bytes())));
        if let Some(position) = self.position
            && self.reason.reports_position()
        {
            entries.push((
                "position",
                map(vec![
                    ("byte", Term::int(position.byte as u64)),
                    ("column", Term::int(position.column as u64)),
                    ("line", Term::int(position.line as u64)),
                ]),
            ));
        }
        entries.extend([
            ("code", Term::text(code)),
            ("message", Term::text(message)),
            ("retry_after_ms", Term::Int(0)),
            ("retryable", Term::Bool(false)),
            ("safe_to_retry", Term::Bool(false)),
        ]);
        entries.sort_by_key(|(key, _)| *key);
        map(entries)
    }
}
