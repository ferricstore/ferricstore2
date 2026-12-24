//! Zero-echo diagnostic messages, hints, and structured context for FQL1
//! failures.

mod binder;

use super::super::super::term::{Term, map};
use super::super::field::{EVENT_PROJECTION_FIELDS, RUN_PROJECTION_FIELDS, SUPPORTED_FIELDS};
use super::super::fql::{MAX_IN_VALUES, MAX_PREDICATES, MAX_RETURN_FIELDS, MAX_TOKENS};
use super::Reason;
use super::cause::Cause;

pub(super) type Diagnostic = (String, String, Option<Term>);

pub(super) fn texts(items: &[&str]) -> Term {
    Term::List(items.iter().map(|item| Term::text(item)).collect())
}

pub(super) fn plain(detail: &str, hint: &str) -> Diagnostic {
    (detail.to_owned(), hint.to_owned(), None)
}

pub(super) fn with_ctx(detail: &str, hint: &str, context: Term) -> Diagnostic {
    (detail.to_owned(), hint.to_owned(), Some(context))
}

pub(super) fn supported_fields_context() -> Term {
    map(vec![
        ("supported_fields", texts(&SUPPORTED_FIELDS)),
        (
            "supported_projection_fields",
            map(vec![
                ("events", texts(&EVENT_PROJECTION_FIELDS)),
                ("runs", texts(&RUN_PROJECTION_FIELDS)),
            ]),
        ),
    ])
}

/// Renders a zero-echo `(detail, hint, context)` triple for `(reason, cause)`.
pub(super) fn render(reason: Reason, cause: Option<&Cause>) -> Diagnostic {
    let Some(cause) = cause else {
        return binder::fallback(reason);
    };
    render_lex_and_header(cause)
        .or_else(|| render_clause(cause))
        .or_else(|| render_projection_and_point(cause))
        .or_else(|| render_tail(cause))
        .unwrap_or_else(|| binder::render(cause))
}

fn render_lex_and_header(cause: &Cause) -> Option<Diagnostic> {
    Some(match cause {
        Cause::UnterminatedString => plain(
            "Unterminated single-quoted string literal starting at the reported position.",
            "Close the string with a matching single quote ('); escape a literal apostrophe as ''.",
        ),
        Cause::EmptyParameterName => plain(
            "Empty parameter name after '@' at the reported position.",
            "Follow '@' with a parameter name (for example, FROM runs WHERE partition_key = @tenant ...).",
        ),
        Cause::BareMinus => plain(
            "Unexpected '-' without following digits at the reported position.",
            "Use '-' only immediately before an integer literal (for example, -5) or inside a single-quoted string.",
        ),
        Cause::UnexpectedChar => plain(
            "Unexpected character at the reported position; FQL1 does not support this symbol.",
            "Use single-quoted strings ('...'), integers, @params, and FQL1 operators (=, IN, BETWEEN, FROM ... TO, IS NULL, IS MISSING); FQL1 has no <, >, !=, or double quotes.",
        ),
        Cause::ExpectedFrom => plain(
            "Expected FROM at the reported position.",
            "FQL1 is not SQL: start with FROM runs WHERE ... or FROM events WHERE ..., optionally preceded by EXPLAIN or EXPLAIN ANALYZE.",
        ),
        Cause::ExpectedSource => plain(
            "Expected a query source name after FROM at the reported position.",
            "Specify FROM runs or FROM events (unquoted).",
        ),
        Cause::UnsupportedSource => with_ctx(
            "The source at the reported position is not available in FQL1.",
            "Use FROM runs or FROM events.",
            map(vec![("supported_sources", texts(&["events", "runs"]))]),
        ),
        Cause::MissingWhere => plain(
            "Missing WHERE clause after the query source at the reported position.",
            "Add WHERE predicates. Point reads require run_id (plus partition_key for explicitly partitioned runs) and RETURN RECORD. Collection reads require partition_key = <value>, ORDER BY, LIMIT, and RETURN RECORDS.",
        ),
        Cause::TooManyTokens => with_ctx(
            "Query exceeds FQL1's 256-token budget at the reported position.",
            "Simplify the query to at most 256 tokens or split it into smaller queries.",
            map(vec![("max_tokens", Term::int(MAX_TOKENS as u64))]),
        ),
        Cause::TooManyPredicates => with_ctx(
            "WHERE clause exceeds FQL1's 12-predicate limit at the reported position.",
            "Combine equality checks with IN (...) or reduce WHERE to at most 12 predicates.",
            map(vec![("max_predicates", Term::int(MAX_PREDICATES as u64))]),
        ),
        _ => return None,
    })
}

fn render_clause(cause: &Cause) -> Option<Diagnostic> {
    Some(match cause {
        Cause::MissingField => plain(
            "Expected a field name at the reported position.",
            "Supply a supported field name (for example, partition_key, state, updated_at_ms, or attribute.<name>).",
        ),
        Cause::InvalidMetadataKey => with_ctx(
            "Invalid metadata key name at the reported position.",
            "Metadata keys must be non-empty UTF-8 of at most 64 bytes and must not start with '__' (reserved).",
            supported_fields_context(),
        ),
        Cause::InvalidMetadataState => with_ctx(
            "Invalid state name in state_meta selector at the reported position.",
            "State names in state_meta['<state>']['<name>'] must be non-empty UTF-8 of at most 64 bytes.",
            supported_fields_context(),
        ),
        Cause::UnknownField => with_ctx(
            "The field at the reported position is not available in FQL1.",
            "Use a built-in field, attribute.<name> / attribute['<name>'] (not attr.*), or state_meta.<state>.<name> / state_meta['<state>']['<name>']; see context.supported_fields.",
            supported_fields_context(),
        ),
        Cause::UnsupportedEventProjectionField => with_ctx(
            "The projection field at the reported position is not available for FROM events.",
            "Event projections only allow event_id, fields, and fields['<name>']; see context.supported_projection_fields.events.",
            supported_fields_context(),
        ),
        Cause::EventIdInRunProjection => with_ctx(
            "event_id cannot be projected from FROM runs.",
            "Remove event_id from the FROM runs projection, or query FROM events for history event rows.",
            supported_fields_context(),
        ),
        Cause::MissingBracket => plain(
            "Malformed bracketed metadata selector at the reported position.",
            "Use attribute['<name>'], state_meta['<state>']['<name>'], or fields['<name>'] with single-quoted keys inside brackets.",
        ),
        Cause::InvalidOperator => plain(
            "Unsupported or missing predicate operator at the reported position.",
            "FQL1 predicates support only =, IN (...), IS NULL, IS MISSING, BETWEEN <low> AND <high>, and FROM <start> TO <end>.",
        ),
        Cause::InvalidIsTarget => plain(
            "Expected NULL or MISSING after IS at the reported position.",
            "Use <field> IS NULL or <field> IS MISSING (IS NOT NULL is not supported in FQL1).",
        ),
        Cause::ExpectedInOpenParen => plain(
            "Expected '(' immediately after IN at the reported position.",
            "Write IN ('val1', 'val2') with 1 to 20 comma-separated values in parentheses.",
        ),
        Cause::EmptyInList => plain(
            "IN () list at the reported position cannot be empty.",
            "Provide between 1 and 20 values inside IN (...).",
        ),
        Cause::TrailingCommaInInList => plain(
            "Trailing comma before ')' in IN (...) list at the reported position.",
            "Remove the trailing comma inside IN (...).",
        ),
        Cause::TooManyInValues => with_ctx(
            "IN (...) list exceeds FQL1's 20-value limit at the reported position.",
            "Reduce the IN (...) list to at most 20 distinct values or split into multiple queries.",
            map(vec![("max_in_values", Term::int(MAX_IN_VALUES as u64))]),
        ),
        Cause::MalformedInList => plain(
            "Expected ',' or ')' inside IN (...) list at the reported position.",
            "Separate IN values with commas and close the list with ')'.",
        ),
        Cause::InvalidRangeSeparator => plain(
            "Expected AND after BETWEEN or TO after FROM at the reported position.",
            "Use <field> BETWEEN <low> AND <high> (inclusive) or <field> FROM <start> TO <end> (half-open).",
        ),
        Cause::InvalidPredicateValue => plain(
            "Expected a predicate value at the reported position.",
            "Use a single-quoted string ('value'), a 64-bit signed integer literal, or a @param placeholder (booleans and floats must be passed via @param).",
        ),
        Cause::IntegerLiteralOutOfRange => plain(
            "Integer literal is outside the signed 64-bit integer range.",
            "Use an integer between -9223372036854775808 and 9223372036854775807.",
        ),
        _ => return None,
    })
}

fn render_projection_and_point(cause: &Cause) -> Option<Diagnostic> {
    Some(match cause {
        Cause::EmptyProjection => plain(
            "Return projection list '()' at the reported position cannot be empty.",
            "List 1 to 32 fields inside RETURN RECORD(S) (...), or omit the parentheses for the full allowlisted record.",
        ),
        Cause::TrailingCommaInProjection => plain(
            "Trailing comma before ')' in return projection at the reported position.",
            "Remove the trailing comma from the RETURN projection field list.",
        ),
        Cause::MalformedProjectionList => plain(
            "Expected ',' or ')' in return projection list at the reported position.",
            "Separate projected fields with commas and close the list with ')'.",
        ),
        Cause::DuplicateProjectionField => plain(
            "The return projection names the same result field more than once.",
            "Remove the duplicate field; projection order does not change the returned map.",
        ),
        Cause::TooManyProjectionFields => with_ctx(
            "The return projection exceeds FQL1's 32-field limit.",
            "Select fewer fields or use bare RETURN RECORD or RETURN RECORDS for the complete allowlisted record.",
            map(vec![(
                "max_projection_fields",
                Term::int(MAX_RETURN_FIELDS as u64),
            )]),
        ),
        Cause::UnsupportedReturnForSource => plain(
            "Unsupported RETURN clause for this query shape or source at the reported position.",
            "Use RETURN RECORD or RETURN COUNT on FROM runs (without ORDER BY/LIMIT), or ORDER BY ... LIMIT <1..100> RETURN RECORDS for runs collections and FROM events.",
        ),
        Cause::PointReadTooManyPredicates => plain(
            "RETURN RECORD point reads accept at most 2 predicates (run_id and optional partition_key).",
            "Keep only run_id = <id> (and partition_key = <p> for explicitly partitioned runs), or use ORDER BY ... LIMIT ... RETURN RECORDS.",
        ),
        Cause::PointReadInvalidPredicate => plain(
            "RETURN RECORD point reads only allow equality predicates on run_id and partition_key.",
            "Use WHERE run_id = @id (and partition_key = @p for explicitly partitioned runs) with RETURN RECORD, or use RETURN RECORDS / RETURN COUNT.",
        ),
        Cause::PointReadMissingRunId => plain(
            "RETURN RECORD point read is missing a run_id = <id> predicate.",
            "Add run_id = @id to WHERE for RETURN RECORD, or use ORDER BY ... LIMIT ... RETURN RECORDS for a collection read.",
        ),
        Cause::PointReadMissingPartitionKey => plain(
            "Two-predicate RETURN RECORD point read must pair run_id = <id> with partition_key = <p>.",
            "Use WHERE partition_key = @p AND run_id = @id RETURN RECORD (or only run_id = @id for auto-bucketed runs).",
        ),
        _ => return None,
    })
}

fn render_tail(cause: &Cause) -> Option<Diagnostic> {
    Some(match cause {
        Cause::ExpectedOrderBy => plain(
            "Expected ORDER BY (or RETURN RECORD / RETURN COUNT) at the reported position.",
            "FQL1 joins predicates only with AND (no OR/NOT). Collection and event queries require ORDER BY <field> ASC|DESC LIMIT <1..100> RETURN RECORDS.",
        ),
        Cause::TooManyOrderFields => with_ctx(
            "ORDER BY accepts at most 2 sort fields.",
            "Specify 1 or 2 distinct built-in integer fields in ORDER BY (ties break by SHA-256 of id).",
            map(vec![("max_order_fields", Term::Int(2))]),
        ),
        Cause::MissingOrderDirection => plain(
            "Missing ASC or DESC sort direction in ORDER BY at the reported position.",
            "Specify ASC or DESC explicitly after each ORDER BY field (for example, ORDER BY updated_at_ms DESC).",
        ),
        Cause::MissingLimit => plain(
            "Missing LIMIT clause after ORDER BY at the reported position.",
            "Add LIMIT <1..100> (an integer literal) after ORDER BY.",
        ),
        Cause::LimitOutOfRange => with_ctx(
            "LIMIT value at the reported position is outside FQL1's 1..=100 range.",
            "Use an integer literal between 1 and 100 for LIMIT.",
            map(vec![
                ("max_limit", Term::Int(100)),
                ("min_limit", Term::Int(1)),
            ]),
        ),
        Cause::NonIntegerLimit => with_ctx(
            "LIMIT at the reported position must be a literal integer, not a parameter or keyword.",
            "Write a literal integer between 1 and 100 directly in the query (for example, LIMIT 25).",
            map(vec![
                ("max_limit", Term::Int(100)),
                ("min_limit", Term::Int(1)),
            ]),
        ),
        Cause::CursorInExplain => plain(
            "EXPLAIN and EXPLAIN ANALYZE plan a fresh query and do not accept a pagination cursor.",
            "Remove CURSOR, or execute the query without an EXPLAIN prefix to resume a page.",
        ),
        Cause::CursorMustBeParameter => plain(
            "CURSOR at the reported position requires a @param placeholder, not a literal string.",
            "Write CURSOR @cursor and pass the opaque token in params.",
        ),
        Cause::MissingReturnRecords => plain(
            "Expected RETURN RECORDS after LIMIT/CURSOR at the reported position.",
            "End ordered queries with RETURN RECORDS (or RETURN RECORDS (field1, ...)); RETURN COUNT does not accept ORDER BY, LIMIT, or CURSOR.",
        ),
        Cause::HistoryInvalidOrder => plain(
            "FROM events queries must order exclusively by event_id (ASC or DESC).",
            "Use ORDER BY event_id ASC or ORDER BY event_id DESC with FROM events.",
        ),
        Cause::HistoryInvalidPredicate => plain(
            "FROM events WHERE clause only accepts equality predicates on run_id and optional partition_key.",
            "Use WHERE run_id = @id (and optional partition_key = @p) with FROM events.",
        ),
        Cause::HistoryRunScope => plain(
            "FROM events requires exactly one run_id = <id> predicate and at most one partition_key = <p> predicate.",
            "Scope FROM events with WHERE run_id = @id (and partition_key = @p for explicitly partitioned runs).",
        ),
        Cause::TrailingTokens => plain(
            "Unexpected trailing token at the reported position after the end of the query.",
            "Remove extra tokens or semicolons after RETURN; FQL1 accepts at most one optional trailing ';'.",
        ),
        _ => return None,
    })
}
