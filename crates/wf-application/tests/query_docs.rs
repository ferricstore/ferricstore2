//! `docs/flow-query.md` holds: its queries are ones the node takes, its
//! mistakes answer the codes it says, and its codes, reply and limits are
//! the node's own.

use wf_application::commands::flow::query::{Query, Reason, fql, parse_text};
use wf_application::commands::flow::{FlowError, Term};

type Checked = Result<(), Box<dyn std::error::Error>>;

fn guide() -> std::io::Result<String> {
    std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../docs/flow-query.md"
    ))
}

/// The code blocks of `language`.
fn blocks<'a>(guide: &'a str, language: &str) -> Vec<&'a str> {
    let open = format!("\n```{language}\n");
    guide
        .split(open.as_str())
        .skip(1)
        .filter_map(|rest| rest.split("\n```").next())
        .collect()
}

/// The names after `@` in `query`, each once.
fn parameters(query: &str) -> Vec<&str> {
    let mut names = Vec::new();
    for rest in query.split('@').skip(1) {
        let name = rest
            .split(|sign: char| !(sign.is_ascii_alphanumeric() || sign == '_'))
            .next()
            .unwrap_or_default();
        if !names.contains(&name) {
            names.push(name);
        }
    }
    names
}

/// Asks `query` with a value for each parameter: numbers that rise, which
/// are a time, a text or a cursor as the query needs.
fn ask(query: &str) -> Result<Query, FlowError> {
    let mut words = vec![Term::text("FQL1"), Term::text(query)];
    for (index, name) in parameters(query).into_iter().enumerate() {
        words.push(Term::text(name));
        words.push(Term::text(&format!("17981381691970{index:02}")));
    }
    parse_text(&words)
}

fn reply(query: &str) -> Result<Term, String> {
    match ask(query) {
        Err(FlowError::Query(failure)) => Ok(failure.payload()),
        other => Err(format!("{query}: a refusal expected, got {other:?}")),
    }
}

fn text_of(reply: &Term, key: &str) -> String {
    match reply.get(key.as_bytes()) {
        Some(Term::Bin(bytes)) => String::from_utf8_lossy(bytes).into_owned(),
        _ => String::new(),
    }
}

/// The cells of each row of the table under `heading`, its head left out.
fn table<'a>(guide: &'a str, heading: &str) -> Vec<Vec<&'a str>> {
    guide
        .split(heading)
        .nth(1)
        .unwrap_or_default()
        .lines()
        .skip_while(|line| !line.starts_with('|'))
        .take_while(|line| line.starts_with('|'))
        .skip(2)
        .map(|line| line.trim_matches('|').split('|').map(str::trim).collect())
        .collect()
}

#[test]
fn every_query_in_the_guide_is_one_the_node_takes() -> Checked {
    let guide = guide()?;
    let queries = blocks(&guide, "fql");
    assert!(queries.len() >= 14, "{} queries", queries.len());
    for query in queries {
        ask(query).map_err(|error| format!("{query}: {error}"))?;
    }
    Ok(())
}

#[test]
fn every_mistake_in_the_guide_answers_its_code() -> Checked {
    let guide = guide()?;
    let rows = table(&guide, "\n## Common mistakes\n");
    assert!(rows.len() >= 20, "{} mistakes", rows.len());
    for row in rows {
        let [query, code, instead] = row.as_slice() else {
            return Err(format!("three cells expected: {row:?}").into());
        };
        let reply = reply(query.trim_matches('`'))?;
        assert_eq!(format!("`{}`", text_of(&reply, "code")), *code, "{query}");
        assert!(!instead.is_empty(), "{query}: no fix");
    }
    Ok(())
}

#[test]
fn the_guide_lists_every_code_once() -> Checked {
    let guide = guide()?;
    let errors = guide.split("\n## Errors\n").nth(1).unwrap_or_default();
    let mut listed: Vec<String> = table(errors, "Sending a refused query")
        .iter()
        .filter_map(|row| row.first())
        .map(|code| code.trim_matches('`').to_owned())
        .collect();
    let mut codes: Vec<String> = Reason::ALL
        .iter()
        .map(|reason| reason.code().to_owned())
        .collect();
    listed.sort();
    codes.sort();
    assert_eq!(listed, codes);
    Ok(())
}

#[test]
fn the_refusal_in_the_guide_is_the_nodes_own() -> Checked {
    let guide = guide()?;
    let query = blocks(&guide, "fql-refused");
    let query = query.first().ok_or("no refused query")?;
    let reply = reply(query)?;
    let shown = blocks(&guide, "json")
        .into_iter()
        .find(|block| block.contains("\"hint\""))
        .ok_or("no refusal shown")?;
    for key in ["code", "message", "detail", "hint"] {
        let line = format!("\"{key}\": \"{}\"", text_of(&reply, key));
        assert!(shown.contains(&line), "{line}");
    }
    let position = reply.get(b"position").ok_or("no position")?;
    let place = |key: &str| match position.get(key.as_bytes()) {
        Some(Term::Int(at)) => *at,
        _ => 0,
    };
    let line = format!(
        "\"position\": {{\"byte\": {}, \"line\": {}, \"column\": {}}}",
        place("byte"),
        place("line"),
        place("column")
    );
    assert!(shown.contains(&line), "{line}");
    Ok(())
}

#[test]
fn the_guide_states_the_parsers_limits() -> Checked {
    let guide = guide()?;
    let limits = table(&guide, "\n## Limits\n");
    let limit = |name: &str| {
        limits
            .iter()
            .find(|row| row.first() == Some(&name))
            .and_then(|row| row.get(1).copied())
            .unwrap_or_default()
            .replace(',', "")
    };
    assert_eq!(
        limit("query"),
        format!("{} bytes {} tokens", fql::MAX_QUERY_BYTES, fql::MAX_TOKENS)
    );
    assert_eq!(limit("predicates"), fql::MAX_PREDICATES.to_string());
    assert_eq!(limit("values in one `IN`"), fql::MAX_IN_VALUES.to_string());
    assert_eq!(
        limit("fields in `RETURN`"),
        fql::MAX_RETURN_FIELDS.to_string()
    );
    Ok(())
}
