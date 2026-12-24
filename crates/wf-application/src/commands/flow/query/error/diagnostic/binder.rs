//! Binder, version, cursor runtime, and fallback diagnostics for FQL1.

use super::super::super::super::term::{Term, map};
use super::super::super::field::{Field, ValueType};
use super::super::super::fql::MAX_QUERY_BYTES;
use super::super::Reason;
use super::super::cause::Cause;
use super::{Diagnostic, plain, supported_fields_context, texts, with_ctx};

const ORDER_FIELDS: [&str; 8] = [
    "attempts",
    "created_at_ms",
    "lease_deadline_ms",
    "max_active_ms",
    "next_run_at_ms",
    "priority",
    "updated_at_ms",
    "version",
];

const TIME_FIELDS: [&str; 4] = [
    "created_at_ms",
    "lease_deadline_ms",
    "next_run_at_ms",
    "updated_at_ms",
];

/// Closed-set label for `field` so dynamic attribute or state metadata names
/// are never echoed in diagnostics.
const fn safe_field_label(field: &Field) -> &'static str {
    match field {
        Field::PartitionKey => "partition_key",
        Field::RunId => "run_id",
        Field::EventId => "event_id",
        Field::Type => "type",
        Field::State => "state",
        Field::Version => "version",
        Field::Priority => "priority",
        Field::CreatedAtMs => "created_at_ms",
        Field::UpdatedAtMs => "updated_at_ms",
        Field::NextRunAtMs => "next_run_at_ms",
        Field::LeaseDeadlineMs => "lease_deadline_ms",
        Field::Attempts => "attempts",
        Field::RunState => "run_state",
        Field::MaxActiveMs => "max_active_ms",
        Field::ParentFlowId => "parent_flow_id",
        Field::RootFlowId => "root_flow_id",
        Field::CorrelationId => "correlation_id",
        Field::Attribute(_) => "attribute.<name>",
        Field::StateMeta(..) => "state_meta.<state>.<name>",
    }
}

pub(super) fn render(cause: &Cause) -> Diagnostic {
    if let Some(found) = render_cursor(cause) {
        return found;
    }
    if let Some(found) = render_params_and_types(cause) {
        return found;
    }
    render_scope_and_order(cause)
}

fn render_cursor(cause: &Cause) -> Option<Diagnostic> {
    Some(match cause {
        Cause::CursorTooShort => with_ctx(
            "Cursor token is shorter than the minimum 16-byte FQL1 cursor length.",
            "Pass the exact opaque cursor string returned in page.cursor from the previous page.",
            map(vec![("min_cursor_bytes", Term::Int(16))]),
        ),
        Cause::CursorTooLarge => with_ctx(
            "Cursor token exceeds the 4,096-byte FQL1 cursor limit.",
            "Pass the unmodified cursor string returned in page.cursor from the previous page.",
            map(vec![("max_cursor_bytes", Term::Int(4_096))]),
        ),
        Cause::CursorInvalidType => plain(
            "The CURSOR parameter must be a string.",
            "Bind CURSOR @param to the opaque string returned in page.cursor.",
        ),
        Cause::CursorMalformed => plain(
            "Cursor token is malformed or uses an unsupported cursor format.",
            "Pass the unmodified cursor string returned in page.cursor, or omit CURSOR to restart from page 1.",
        ),
        Cause::CursorUnauthenticated => plain(
            "Cursor authentication failed: the token was altered, issued by a different node or shard, or invalidated by a node restart.",
            "Restart pagination from the first page without CURSOR; cursor signing keys are ephemeral per shard and reset on restart.",
        ),
        Cause::CursorQueryMismatch => plain(
            "Cursor was issued for a different query: its source, predicates, parameter values or ORDER BY differ.",
            "Send a cursor only with the same query and the same parameter values, or omit CURSOR to start a new query.",
        ),
        Cause::CursorExpired => with_ctx(
            "Cursor has expired; FQL1 cursors have a 5-minute TTL.",
            "Re-run the query without CURSOR to start a fresh pagination sequence.",
            map(vec![("cursor_ttl_ms", Term::Int(300_000))]),
        ),
        Cause::EventCursorNotFound => plain(
            "The event referenced by the cursor no longer exists in this run's history.",
            "The run or its history may have been pruned or removed; re-run FROM events without CURSOR.",
        ),
        _ => return None,
    })
}

fn render_params_and_types(cause: &Cause) -> Option<Diagnostic> {
    Some(match cause {
        Cause::UnsupportedVersion => with_ctx(
            "The supplied query language version is not supported.",
            "Set version to \"FQL1\".",
            map(vec![("supported_versions", texts(&["FQL1"]))]),
        ),
        Cause::QueryTooLarge => with_ctx(
            "Query text exceeds the 16,384-byte FQL1 limit.",
            "Shorten the query text or move large values into named @param parameters.",
            map(vec![("max_query_bytes", Term::int(MAX_QUERY_BYTES as u64))]),
        ),
        Cause::TooManyParameters => with_ctx(
            "Query declares more than 64 distinct named parameters.",
            "Reuse parameter names or reduce distinct @param placeholders to at most 64.",
            map(vec![("max_parameters", Term::Int(64))]),
        ),
        Cause::MissingParameters(missing) => render_missing(missing),
        Cause::UnexpectedParameter { expected, supplied } => with_ctx(
            &format!(
                "Query declares {expected} named parameter(s), but {supplied} were supplied."
            ),
            "Remove unused keys from params so only parameters referenced by @name in the query are supplied.",
            map(vec![
                ("expected_parameters", Term::int(*expected as u64)),
                ("supplied_parameters", Term::int(*supplied as u64)),
            ]),
        ),
        Cause::ParameterNameTooLong => with_ctx(
            "A named parameter in the query has a name longer than 128 bytes.",
            "Shorten the @name to at most 128 bytes, in the query and in params.",
            map(vec![("max_parameter_name_bytes", Term::Int(128))]),
        ),
        Cause::ParameterTypeMismatch(field) => render_type_mismatch(field),
        Cause::RangeBoundTypeMismatch => plain(
            "Lower and upper bounds of a BETWEEN or FROM ... TO predicate have different types.",
            "Give both bounds the same type (two integers or two strings); on attribute and state_meta fields, write both as literals or both as @params.",
        ),
        Cause::EmptyKeywordValue(field) => (
            format!(
                "Field {} does not accept an empty string.",
                safe_field_label(field)
            ),
            "Provide a non-empty string value (only attribute and state_meta fields allow empty strings).".to_owned(),
            None,
        ),
        Cause::ValueTooLarge { limit } => with_ctx(
            &format!("Predicate value exceeds the {limit}-byte limit for this field."),
            "Shorten the value to at most context.max_value_bytes (256 B for metadata, 1,024 B for built-in text, 65,483 B for run_id, 65,535 B for partition_key).",
            map(vec![("max_value_bytes", Term::int(*limit as u64))]),
        ),
        _ => return None,
    })
}

fn render_scope_and_order(cause: &Cause) -> Diagnostic {
    match cause {
        Cause::TimeWindowNonTimeField(field) => (
            format!(
                "FROM ... TO time-window predicates are not supported on {}.",
                safe_field_label(field)
            ),
            "Use FROM <start> TO <end> only on timestamp fields (created_at_ms, updated_at_ms, next_run_at_ms, lease_deadline_ms), or use BETWEEN <low> AND <high>.".to_owned(),
            Some(map(vec![("supported_time_fields", texts(&TIME_FIELDS))])),
        ),
        Cause::MissingPartitionKey => plain(
            "Collection and count queries require a partition_key equality predicate.",
            "Add partition_key = @partition (or a single-quoted partition string) to the WHERE clause.",
        ),
        Cause::PartitionKeyNotEquality => plain(
            "partition_key must use an equality predicate (=) in collection and count queries.",
            "Replace the partition_key predicate with partition_key = @partition; IN, BETWEEN, and IS NULL/MISSING are not allowed on partition_key.",
        ),
        Cause::MultiplePartitionKeys => plain(
            "Collection and count queries allow at most one partition_key predicate.",
            "Keep exactly one partition_key = <value> predicate in WHERE.",
        ),
        Cause::OrderByMetadataField => with_ctx(
            "ORDER BY does not support attribute or state_meta fields.",
            "Order by 1 or 2 built-in integer fields listed in context.supported_order_fields.",
            map(vec![("supported_order_fields", texts(&ORDER_FIELDS))]),
        ),
        Cause::OrderByNonIntegerField(field) => (
            format!(
                "ORDER BY field {} is not an integer field.",
                safe_field_label(field)
            ),
            "Order by 1 or 2 built-in integer fields listed in context.supported_order_fields."
                .to_owned(),
            Some(map(vec![("supported_order_fields", texts(&ORDER_FIELDS))])),
        ),
        Cause::DuplicateOrderField(field) => (
            format!("ORDER BY repeats field {}.", safe_field_label(field)),
            "List each ORDER BY field at most once (up to 2 distinct built-in integer fields)."
                .to_owned(),
            None,
        ),
        Cause::DuplicateInValue => plain(
            "An IN (...) predicate contains duplicate values.",
            "Remove duplicate entries from the IN (...) list.",
        ),
        Cause::ReversedRange => plain(
            "A BETWEEN or FROM ... TO range has a lower bound greater than its upper bound.",
            "Ensure the first bound is less than or equal to the second bound.",
        ),
        _ => fallback(Reason::InvalidSyntax),
    }
}

fn render_missing(missing: &[String]) -> Diagnostic {
    let names = |count: usize| {
        Term::List(
            missing
                .iter()
                .take(count)
                .map(|name| Term::text(name))
                .collect(),
        )
    };
    match missing {
        [] => plain(
            "A required named parameter declared in the query was not supplied.",
            "Supply every @name parameter referenced in the query.",
        ),
        [name] => (
            format!("Missing named parameter: @{name}."),
            format!("Add {name} to the parameters object, without the @."),
            Some(map(vec![("missing_parameters", names(1))])),
        ),
        [first, ..] => (
            format!(
                "Missing {} named parameters; first: @{first}.",
                missing.len()
            ),
            "Add the missing names to the parameters object, without the @.".to_owned(),
            Some(map(vec![
                ("missing_parameter_count", Term::int(missing.len() as u64)),
                ("missing_parameters", names(16)),
            ])),
        ),
    }
}

fn render_type_mismatch(field: &Field) -> Diagnostic {
    let name = safe_field_label(field);
    match field.value_type() {
        ValueType::Integer => (
            format!("Field {name} requires a 64-bit signed integer value."),
            "Pass an integer literal or signed 64-bit integer @param (no quotes or decimals)."
                .to_owned(),
            None,
        ),
        ValueType::Keyword => (
            format!("Field {name} requires a string value."),
            "Pass a single-quoted string literal ('value') or a string @param.".to_owned(),
            None,
        ),
        ValueType::Dynamic => (
            format!("Field {name} requires a string, 64-bit integer, finite float, or boolean value."),
            "Pass a string, integer, finite float, or boolean @param (null, lists, maps, and NaN/Infinity are not allowed).".to_owned(),
            None,
        ),
    }
}

/// Fallback diagnostic when a [`super::super::Failure`] carries no specific
/// [`Cause`].
pub(super) fn fallback(reason: Reason) -> Diagnostic {
    match reason {
        Reason::DuplicateProjectionField => plain(
            "The return projection names the same result field more than once.",
            "Remove the duplicate field; projection order does not change the returned map.",
        ),
        Reason::InvalidParameters => plain(
            "FLOW.QUERY parameters must be an object mapping parameter names to scalar values.",
            "Pass params as a map of string parameter names to scalar values.",
        ),
        Reason::InvalidParameterType => plain(
            "A query value or parameter does not match the field's required type.",
            "Match each field's type: integers for numeric fields, non-empty strings for built-in text fields, and scalars for attributes/state_meta.",
        ),
        Reason::InvalidSyntax => plain(
            "FQL1 could not parse the query near the reported position.",
            "Use FROM runs|events WHERE ..., optionally prefixed by EXPLAIN or EXPLAIN ANALYZE; collection reads require ORDER BY, LIMIT, and RETURN RECORDS.",
        ),
        Reason::MissingParameter => render_missing(&[]),
        Reason::QueryCursorExpired => render(&Cause::CursorExpired),
        Reason::QueryCursorInvalid => render(&Cause::CursorMalformed),
        Reason::QueryCursorTooLarge => render(&Cause::CursorTooLarge),
        Reason::QueryProjectionLimitExceeded => with_ctx(
            "The return projection exceeds FQL1's bounded field limit.",
            "Select fewer fields or use bare RETURN RECORD or RETURN RECORDS for the complete allowlisted record.",
            map(vec![("max_projection_fields", Term::Int(32))]),
        ),
        Reason::QueryTooLarge => render(&Cause::QueryTooLarge),
        Reason::QueryValueTooLarge => plain(
            "A predicate value exceeds the byte limit for its field.",
            "Shorten the predicate value to fit the field's byte limit.",
        ),
        Reason::UnexpectedParameter => plain(
            "Supplied parameters contain a key not referenced by @name in the query.",
            "Remove unused parameter keys so only parameters declared in the query are supplied.",
        ),
        Reason::UnsupportedField => with_ctx(
            "The field at the reported position is not available in FQL1.",
            "Use a supported predicate field or source-specific projection field; see context.supported_fields.",
            supported_fields_context(),
        ),
        Reason::UnsupportedQueryShape => plain(
            "The query parsed, but its clauses do not match a supported FQL1 request shape.",
            "Point reads require run_id, plus partition_key for explicitly partitioned runs, and RETURN RECORD. Collection reads require a partition_key predicate, integer ORDER BY, LIMIT, and RETURN RECORDS; counts use RETURN COUNT without ordering or limits. Event history requires run_id, optional partition_key, ORDER BY event_id, LIMIT, and RETURN RECORDS.",
        ),
        Reason::UnsupportedQueryVersion => render(&Cause::UnsupportedVersion),
        Reason::UnsupportedSource => with_ctx(
            "The source at the reported position is not available in FQL1.",
            "Use FROM runs or FROM events.",
            map(vec![("supported_sources", texts(&["events", "runs"]))]),
        ),
    }
}
