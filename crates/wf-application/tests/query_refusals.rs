//! What each mistake in a query answers: its code, what is wrong, how to fix
//! it, and where. In the tables `¦` stands before the token the position
//! names (a query without one answers no position), and `zz` is text of the
//! caller's own, which no answer repeats.

use wf_application::commands::flow::query::{Failure, Query, Reason, parse, parse_text};
use wf_application::commands::flow::{FlowError, Term};

/// Mistakes the parser finds: a query, its answer's code, and a part of its
/// detail and of its hint.
const IN_THE_TEXT: &str = r#"
FROM runs WHERE state = ¦'zz | invalid_syntax | Unterminated | matching single quote
FROM runs WHERE state = ¦@ RETURN COUNT | invalid_syntax | Empty parameter name | Follow '@'
FROM runs WHERE priority = ¦- | invalid_syntax | without following digits | -5
FROM runs WHERE priority ¦> 5 RETURN COUNT | invalid_syntax | Unexpected character | no <, >, !=
FROM runs WHERE state = ¦"zz" | invalid_syntax | Unexpected character | double quotes
¦SELECT zz FROM runs | invalid_syntax | Expected FROM | not SQL
FROM ¦'zz' WHERE run_id = 'a' RETURN RECORD | invalid_syntax | Expected a query source | unquoted
FROM ¦zz WHERE run_id = 'a' RETURN RECORD | unsupported_source | not available | FROM runs or FROM events
FROM runs ¦RETURN COUNT | unsupported_query_shape | Missing WHERE | Add WHERE
FROM runs WHERE ¦= 'zz' RETURN COUNT | unsupported_query_shape | Expected a field name | partition_key
FROM runs WHERE attribute[¦'__zz'] = 'a' RETURN COUNT | unsupported_field | Invalid metadata key | reserved
FROM runs WHERE state_meta[¦'']['zz'] = 'a' RETURN COUNT | unsupported_field | Invalid state name | 64 bytes
FROM runs WHERE ¦attr.zz = 'a' RETURN COUNT | unsupported_field | not available | not attr.*
FROM runs WHERE attribute[¦zz] = 'a' RETURN COUNT | unsupported_query_shape | Malformed bracketed | single-quoted keys
FROM runs WHERE state ¦LIKE 'zz' RETURN COUNT | unsupported_query_shape | predicate operator | support only =
FROM runs WHERE state IS ¦NOT NULL RETURN COUNT | unsupported_query_shape | NULL or MISSING | IS NOT NULL is not supported
FROM runs WHERE state IN ¦'zz' RETURN COUNT | unsupported_query_shape | Expected '(' | 1 to 20
FROM runs WHERE state IN (¦) RETURN COUNT | unsupported_query_shape | cannot be empty | between 1 and 20
FROM runs WHERE state IN ('zz',¦) RETURN COUNT | unsupported_query_shape | Trailing comma | Remove
FROM runs WHERE state IN ('a' ¦'zz') RETURN COUNT | unsupported_query_shape | Expected ',' or ')' | commas
FROM runs WHERE updated_at_ms BETWEEN 1 ¦TO 2 RETURN COUNT | unsupported_query_shape | Expected AND after BETWEEN | half-open
FROM runs WHERE state = ¦zz RETURN COUNT | unsupported_query_shape | Expected a predicate value | single-quoted string
FROM runs WHERE partition_key = 'zz' AND priority = 99999999999999999999 RETURN COUNT | invalid_parameter_type | signed 64-bit | 9223372036854775807
FROM runs WHERE run_id = 'zz' RETURN RECORD (¦) | unsupported_query_shape | cannot be empty | 1 to 32
FROM runs WHERE run_id = 'zz' RETURN RECORD (state,¦) | unsupported_query_shape | Trailing comma | Remove
FROM runs WHERE run_id = 'zz' RETURN RECORD (state ¦type) | unsupported_query_shape | Expected ',' or ')' | commas
FROM runs WHERE run_id = 'zz' RETURN RECORD (state, ¦STATE) | duplicate_projection_field | more than once | Remove
FROM runs WHERE run_id = 'zz' RETURN RECORD (¦event_id) | unsupported_field | event_id cannot | FROM events
FROM events WHERE run_id = 'a' ORDER BY event_id ASC LIMIT 5 RETURN RECORDS (¦zz) | unsupported_field | FROM events | event_id, fields
FROM runs WHERE partition_key = 'zz' RETURN ¦RECORDS | unsupported_query_shape | Unsupported RETURN | ORDER BY
FROM events WHERE run_id = 'zz' RETURN ¦COUNT | unsupported_query_shape | Unsupported RETURN | RETURN COUNT on FROM runs
FROM runs WHERE partition_key = 'a' AND run_id = 'zz' AND state = 'b' ¦RETURN RECORD | unsupported_query_shape | at most 2 predicates | Keep only run_id
FROM runs WHERE run_id IN ('zz') ¦RETURN RECORD | unsupported_query_shape | only allow equality | run_id = @id
FROM runs WHERE partition_key = 'zz' ¦RETURN RECORD | unsupported_query_shape | missing a run_id | Add run_id
FROM runs WHERE run_id = 'a' AND run_id = 'zz' ¦RETURN RECORD | unsupported_query_shape | must pair run_id | partition_key = @p AND
FROM runs WHERE partition_key = 'a' ¦OR state = 'zz' RETURN COUNT | unsupported_query_shape | Expected ORDER BY | no OR/NOT
FROM runs WHERE partition_key = 'a' ORDER BY priority ASC, version ASC, ¦attempts ASC LIMIT 5 RETURN RECORDS | unsupported_query_shape | at most 2 | 1 or 2 distinct
FROM runs WHERE partition_key = 'a' ORDER BY ¦run_at_ms DESC LIMIT 5 RETURN RECORDS | unsupported_field | not available | supported_fields
FROM runs WHERE partition_key = 'a' ORDER BY updated_at_ms ¦LIMIT 5 RETURN RECORDS | unsupported_query_shape | Missing ASC or DESC | explicitly
FROM runs WHERE partition_key = 'a' ORDER BY updated_at_ms DESC ¦RETURN RECORDS | unsupported_query_shape | Missing LIMIT | LIMIT <1..100>
FROM runs WHERE partition_key = 'a' ORDER BY updated_at_ms DESC LIMIT ¦500 RETURN RECORDS | unsupported_query_shape | 1..=100 | between 1 and 100
FROM runs WHERE partition_key = 'a' ORDER BY updated_at_ms DESC LIMIT ¦@zz RETURN RECORDS | unsupported_query_shape | must be a literal integer | LIMIT 25
FROM runs WHERE partition_key = 'a' ORDER BY updated_at_ms DESC LIMIT 5 CURSOR ¦'zz' RETURN RECORDS | unsupported_query_shape | requires a @param | CURSOR @cursor
FROM runs WHERE partition_key = 'a' ORDER BY updated_at_ms DESC LIMIT 5¦ | unsupported_query_shape | Expected RETURN RECORDS | End ordered queries
EXPLAIN FROM runs WHERE partition_key = 'a' ORDER BY updated_at_ms DESC LIMIT 5 ¦CURSOR @zz RETURN RECORDS | query_cursor_invalid | fresh query | Remove CURSOR
FROM events WHERE run_id = 'zz' ORDER BY updated_at_ms ASC LIMIT 5 ¦RETURN RECORDS | unsupported_query_shape | exclusively by event_id | ORDER BY event_id ASC
FROM events WHERE run_id = 'a' AND state = 'zz' ORDER BY event_id ASC LIMIT 5 ¦RETURN RECORDS | unsupported_query_shape | only accepts equality | run_id = @id
FROM events WHERE partition_key = 'zz' ORDER BY event_id ASC LIMIT 5 ¦RETURN RECORDS | unsupported_query_shape | exactly one run_id | Scope FROM events
FROM runs WHERE partition_key = 'zz' RETURN COUNT ¦LIMIT 5 | unsupported_query_shape | trailing token | Remove extra
"#;

/// Mistakes found once the query is read, with no position.
const IN_THE_MEANING: &str = r"
FROM runs WHERE state = 'zz' RETURN COUNT | unsupported_query_shape | require a partition_key | Add partition_key
FROM runs WHERE partition_key IN ('zz') RETURN COUNT | unsupported_query_shape | must use an equality | partition_key = @partition
FROM runs WHERE partition_key = 'a' AND partition_key = 'zz' RETURN COUNT | unsupported_query_shape | at most one partition_key | Keep exactly one
FROM runs WHERE partition_key = 'a' AND priority FROM 1 TO 2 RETURN COUNT | unsupported_query_shape | not supported on priority | BETWEEN
FROM runs WHERE partition_key = 'a' ORDER BY attribute.zz ASC LIMIT 5 RETURN RECORDS | unsupported_query_shape | does not support attribute | supported_order_fields
FROM runs WHERE partition_key = 'a' ORDER BY state ASC LIMIT 5 RETURN RECORDS | unsupported_query_shape | state is not an integer field | supported_order_fields
FROM runs WHERE partition_key = 'a' ORDER BY version ASC, version DESC LIMIT 5 RETURN RECORDS | invalid_syntax | repeats field version | at most once
FROM runs WHERE partition_key = 'a' AND state IN ('zz', 'zz') RETURN COUNT | invalid_syntax | duplicate values | Remove duplicate
FROM runs WHERE partition_key = 'a' AND version BETWEEN 9 AND 1 RETURN COUNT | invalid_syntax | lower bound greater | first bound
FROM runs WHERE partition_key = 'a' AND state = 5 RETURN COUNT | invalid_parameter_type | state requires a string | single-quoted
FROM runs WHERE partition_key = 'a' AND priority = 'zz' RETURN COUNT | invalid_parameter_type | priority requires a 64-bit | no quotes
FROM runs WHERE partition_key = 'a' AND attribute.zz BETWEEN 1 AND 'zz' RETURN COUNT | invalid_parameter_type | different types | both bounds
FROM runs WHERE partition_key = 'a' AND type = '' RETURN COUNT | invalid_parameter_type | type does not accept an empty | non-empty
";

fn text(value: &str) -> Term {
    Term::text(value)
}

fn request(query: &str, params: Vec<(&str, Term)>) -> Result<Query, FlowError> {
    let map = |entries: Vec<(&str, Term)>| {
        Term::Map(
            entries
                .into_iter()
                .map(|(key, value)| (key.as_bytes().to_vec(), value))
                .collect(),
        )
    };
    parse(&map(vec![
        ("version", text("FQL1")),
        ("query", text(query)),
        ("params", map(params)),
    ]))
}

/// The failure an answer carries, or its other outcome as an error.
fn failure<T: std::fmt::Debug>(answer: Result<T, FlowError>) -> Result<Failure, String> {
    match answer {
        Err(FlowError::Query(failure)) => Ok(*failure),
        other => Err(format!("a query failure expected, got {other:?}")),
    }
}

fn part(reply: &Term, key: &str) -> String {
    match reply.get(key.as_bytes()) {
        Some(Term::Bin(bytes)) => String::from_utf8_lossy(bytes).into_owned(),
        _ => String::new(),
    }
}

/// Checks one failure's reply: its code, parts of its detail and hint, and
/// the byte it must name.
fn check(failure: &Failure, [code, detail, hint]: [&str; 3], byte: Option<usize>) {
    let reply = failure.payload();
    assert_eq!(part(&reply, "code"), code, "{detail}");
    let (said, advised) = (part(&reply, "detail"), part(&reply, "hint"));
    assert!(said.contains(detail), "{detail}: {said}");
    assert!(advised.contains(hint), "{hint}: {advised}");
    assert!(
        !format!("{said}{advised}").contains("zz"),
        "{said} {advised}"
    );
    // The HTTP API leaves out a longer text.
    assert!(said.len().max(advised.len()) <= 1_024, "{detail}");
    let named = reply
        .get(b"position")
        .and_then(|position| position.get(b"byte"));
    let expected = byte
        .and_then(|byte| i64::try_from(byte).ok())
        .map(Term::Int);
    assert_eq!(named, expected.as_ref(), "{detail}");
}

fn check_table(table: &str) -> Result<usize, String> {
    let mut rows = 0_usize;
    for line in table.lines().filter(|line| !line.is_empty()) {
        let cells: Vec<&str> = line.split(" | ").collect();
        let [marked, code, detail, hint] = cells.as_slice() else {
            return Err(format!("four cells expected: {line}"));
        };
        let byte = marked.find('¦').map(|at| at.saturating_add(1));
        let failure = failure(request(&marked.replace('¦', ""), Vec::new()))
            .map_err(|error| format!("{marked}: {error}"))?;
        check(&failure, [code, detail, hint], byte);
        // A mistake with a cause of its own is never answered in general.
        let words = |failure: &Failure| {
            let reply = failure.payload();
            (part(&reply, "detail"), part(&reply, "hint"))
        };
        let only_one = ["unsupported_source", "duplicate_projection_field"].contains(code);
        assert!(
            only_one || words(&failure) != words(&Failure::new(failure.reason)),
            "{marked}: a general answer"
        );
        rows = rows.saturating_add(1);
    }
    Ok(rows)
}

#[test]
fn a_mistake_in_the_text_names_its_token_and_its_fix() -> Result<(), String> {
    assert_eq!(check_table(IN_THE_TEXT)?, 49);
    Ok(())
}

#[test]
fn a_mistake_in_the_meaning_names_the_field_and_its_fix() -> Result<(), String> {
    assert_eq!(check_table(IN_THE_MEANING)?, 13);
    Ok(())
}

#[test]
fn a_query_past_a_limit_is_told_the_limit() -> Result<(), String> {
    let list = |count: usize, item: &dyn Fn(usize) -> String, between: &str| {
        (0..count).map(item).collect::<Vec<_>>().join(between)
    };
    let shape = "unsupported_query_shape";
    let parameters = (0..4)
        .map(|field| {
            format!(
                "state IN ({})",
                list(17, &|n| format!("@p{field}_{n}"), ", ")
            )
        })
        .collect::<Vec<_>>()
        .join(" AND ");
    for (query, code, detail) in [
        (format!("FROM {}", "a ".repeat(256)), shape, "256-token"),
        (
            format!(
                "FROM runs WHERE {} RETURN COUNT",
                list(13, &|n| format!("version = {n}"), " AND ")
            ),
            shape,
            "12-predicate",
        ),
        (
            format!(
                "FROM runs WHERE version IN ({}) RETURN COUNT",
                list(21, &|n| n.to_string(), ", ")
            ),
            shape,
            "20-value",
        ),
        (
            format!(
                "FROM runs WHERE run_id = 'a' RETURN RECORD ({})",
                list(33, &|n| format!("attribute.a{n}"), ", ")
            ),
            "query_projection_limit_exceeded",
            "32-field",
        ),
        (
            format!("FROM runs WHERE partition_key = 'a' AND {parameters} RETURN COUNT"),
            shape,
            "64 distinct",
        ),
        (
            format!("FROM runs WHERE {} RETURN COUNT", " ".repeat(16_384)),
            "query_too_large",
            "16,384-byte",
        ),
        (
            format!(
                "FROM runs WHERE partition_key = 'a' AND state = @{} RETURN COUNT",
                "n".repeat(129)
            ),
            "invalid_parameter_type",
            "longer than 128 bytes",
        ),
        (
            format!(
                "FROM runs WHERE partition_key = 'a' AND attribute.a = '{}' RETURN COUNT",
                "b".repeat(257)
            ),
            "query_value_too_large",
            "256-byte",
        ),
    ] {
        let reply = failure(request(&query, Vec::new()))?.payload();
        assert_eq!(part(&reply, "code"), code, "{detail}");
        assert!(
            part(&reply, "detail").contains(detail),
            "{detail}: {reply:?}"
        );
        assert!(reply.get(b"context").is_some(), "{detail} has no context");
    }
    Ok(())
}

#[test]
fn a_mistake_in_the_parameters_names_the_parameter_or_field() -> Result<(), String> {
    const QUERY: &str = "FROM runs WHERE partition_key = @tenant AND priority = @level AND attribute.zz = @mark ORDER BY version ASC LIMIT 5 CURSOR @page RETURN RECORDS";
    let cursor = "c".repeat(16);
    let ask = |changed: &str, value: Option<Term>| {
        let mut params = vec![
            ("tenant", text("zz")),
            ("level", Term::Int(5)),
            ("mark", text("zz")),
            ("page", text(&cursor)),
        ];
        params.retain(|(name, _)| *name != changed);
        params.extend(value.map(|value| (changed, value)));
        request(QUERY, params)
    };
    assert!(ask("", None).is_ok());
    let wrong = "invalid_parameter_type";
    for (name, value, code, detail) in [
        (
            "level",
            Some(text("zz")),
            wrong,
            "priority requires a 64-bit",
        ),
        (
            "level",
            Some(Term::Float(1.5)),
            wrong,
            "priority requires a 64-bit",
        ),
        (
            "tenant",
            Some(Term::Int(5)),
            wrong,
            "partition_key requires a string",
        ),
        (
            "tenant",
            Some(text("")),
            wrong,
            "partition_key does not accept an empty",
        ),
        (
            "mark",
            Some(Term::Nil),
            wrong,
            "attribute.<name> requires a string",
        ),
        (
            "mark",
            Some(Term::Float(f64::NAN)),
            wrong,
            "attribute.<name> requires a string",
        ),
        (
            "page",
            Some(Term::Int(5)),
            wrong,
            "CURSOR parameter must be a string",
        ),
        (
            "page",
            Some(text("zz")),
            "query_cursor_invalid",
            "shorter than the minimum",
        ),
        (
            "page",
            Some(text(&"z".repeat(4_097))),
            "query_cursor_too_large",
            "4,096-byte",
        ),
        (
            "level",
            None,
            "missing_parameter",
            "Missing named parameter: @level.",
        ),
        (
            "other",
            Some(text("zz")),
            "unexpected_parameter",
            "4 named parameter(s), but 5",
        ),
    ] {
        let failure = failure(ask(name, value))?;
        check(&failure, [code, detail, ""], None);
    }
    Ok(())
}

#[test]
fn a_name_given_with_its_sign_is_told_to_leave_it_out() -> Result<(), String> {
    let query = "FROM runs WHERE partition_key = @p AND state = @s RETURN COUNT";
    for given in [
        vec![("p", text("zz")), ("@s", text("zz"))],
        vec![("@p", text("zz"))],
    ] {
        let failure = failure(request(query, given))?;
        check(&failure, ["missing_parameter", "@", "without the @"], None);
    }
    Ok(())
}

#[test]
fn text_that_is_no_number_is_refused_for_its_field() -> Result<(), String> {
    let words = [
        "FQL1",
        "FROM runs WHERE partition_key = @p AND priority = @n RETURN COUNT",
        "p",
        "a",
        "n",
        "zz",
    ];
    let failure = failure(parse_text(&words.map(Term::text)))?;
    check(
        &failure,
        [
            "invalid_parameter_type",
            "priority requires a 64-bit",
            "Pass an integer",
        ],
        None,
    );
    Ok(())
}

#[test]
fn every_reason_says_something_without_a_cause() {
    for reason in Reason::ALL {
        let reply = Failure::new(reason).payload();
        for key in ["code", "message", "detail", "hint"] {
            assert!(!part(&reply, key).is_empty(), "{reason:?} has no {key}");
        }
        assert_eq!(part(&reply, "code"), reason.code());
    }
}
