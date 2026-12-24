//! The examples of a page, and when an answer is the one it shows.
//!
//! An example is a block of code in the language `fs`: a command after `> `,
//! over as many lines as its JSON takes, and under it the answer. `...` ends
//! a map whose other fields the page leaves out. A line `# wait 300 ms: ...`
//! waits; any other comment is for the reader.

use std::collections::HashMap;
use std::iter::Peekable;
use std::time::Duration;

use serde_json::Value;

use super::TestResult;

/// The key that `...` in a map becomes, so that it is JSON.
const MORE: &str = "...";

/// One line or command of an example.
pub(super) enum Step {
    /// The reader waits this long.
    Wait(Duration),
    /// A command and the answer the page shows, where it shows one.
    Ask {
        command: Value,
        answer: Option<Value>,
    },
}

/// The steps of every example in `page`.
pub(super) fn steps(page: &str) -> TestResult<Vec<Step>> {
    let mut steps = Vec::new();
    for block in page.split("\n```fs\n").skip(1) {
        let block = block.split("\n```").next().unwrap_or_default();
        let mut lines = block.lines().peekable();
        while let Some(line) = lines.next() {
            if let Some(command) = line.strip_prefix("> ") {
                steps.push(Step::Ask {
                    command: command_of(command, &mut lines)?,
                    answer: shown(&answer_of(&mut lines))?,
                });
            } else if let Some(wait) = line
                .strip_prefix("# wait ")
                .and_then(|rest| rest.split_once(" ms"))
            {
                steps.push(Step::Wait(Duration::from_millis(wait.0.parse()?)));
            }
        }
    }
    Ok(steps)
}

/// The command that begins with `first` and takes from `lines` what its JSON
/// needs.
fn command_of<'a>(first: &str, lines: &mut impl Iterator<Item = &'a str>) -> TestResult<Value> {
    let mut text = first.to_owned();
    loop {
        if let Ok(command) = serde_json::from_str(&text) {
            return Ok(command);
        }
        let next = lines
            .next()
            .ok_or_else(|| format!("not a command: {text}"))?;
        text = text + "\n" + next;
    }
}

/// The lines up to the next command, comment or empty line.
fn answer_of<'a>(lines: &mut Peekable<impl Iterator<Item = &'a str>>) -> String {
    let mut answer = String::new();
    while let Some(line) = lines.next_if(|line| !line.is_empty() && !line.starts_with(['>', '#'])) {
        answer = answer + line + "\n";
    }
    answer
}

/// The answer a page shows, `None` where it shows none.
fn shown(text: &str) -> TestResult<Option<Value>> {
    if text.is_empty() {
        return Ok(None);
    }
    let whole = text
        .replace(", ...}", &format!(", \"{MORE}\": 0}}"))
        .replace(",\n ...}", &format!(", \"{MORE}\": 0}}"));
    // The dots may stand on a line of their own, however far in.
    let whole = whole
        .lines()
        .map(|line| match line.trim_start() {
            rest if rest.starts_with("...}") => line.replacen("...", &format!("\"{MORE}\": 0"), 1),
            _ => line.to_owned(),
        })
        .collect::<Vec<_>>()
        .join("\n");
    serde_json::from_str(&whole)
        .map(Some)
        .map_err(|error| format!("not an answer ({error}): {text}").into())
}

/// The values a node chose anew where a page shows older ones: times, lease
/// tokens, references. A later command that names the page's asks for the
/// node's.
#[derive(Default)]
pub(super) struct Renamed(HashMap<String, Value>);

impl Renamed {
    /// `command` with the node's values for the page's.
    pub(super) fn apply(&self, command: &Value) -> Value {
        match command {
            Value::Array(items) => items.iter().map(|item| self.apply(item)).collect(),
            Value::Object(fields) => fields
                .iter()
                .map(|(key, value)| (key.clone(), self.apply(value)))
                .collect(),
            value => self.0.get(&value.to_string()).unwrap_or(value).clone(),
        }
    }

    /// Compares what a page shows with what the node answered.
    ///
    /// # Errors
    /// The first difference, by its place.
    pub(super) fn compare(&mut self, page: &Value, node: &Value, at: &str) -> Result<(), String> {
        match (page, node) {
            (Value::Object(shown), Value::Object(got)) => {
                for (key, value) in shown.iter().filter(|(key, _)| *key != MORE) {
                    let answered = got
                        .get(key)
                        .ok_or_else(|| format!("{at}.{key} is not in the answer"))?;
                    self.compare(value, answered, &format!("{at}.{key}"))?;
                }
                let hidden = got.keys().find(|key| !shown.contains_key(*key));
                match hidden {
                    Some(key) if !shown.contains_key(MORE) => {
                        Err(format!("{at}.{key} is not on the page"))
                    }
                    _ => Ok(()),
                }
            }
            (Value::Array(shown), Value::Array(got)) if shown.len() == got.len() => shown
                .iter()
                .zip(got)
                .enumerate()
                .try_for_each(|(index, (value, answered))| {
                    self.compare(value, answered, &format!("{at}[{index}]"))
                }),
            _ if page == node => Ok(()),
            _ if chosen(page, node)
                || at.ends_with(".retry_after_ms") && both_seconds(page, node) =>
            {
                self.0.insert(page.to_string(), node.clone());
                Ok(())
            }
            _ => Err(format!("{at}: the page has {page}, the node {node}")),
        }
    }
}

/// Whether both are waits of a second or more, which shrink as time passes.
fn both_seconds(page: &Value, node: &Value) -> bool {
    [page, node]
        .iter()
        .all(|value| value.as_u64().is_some_and(|ms| ms >= 1_000))
}

/// Whether the two differ only in what a node chooses anew: a time in
/// milliseconds, or a run of twenty letters or more.
fn chosen(page: &Value, node: &Value) -> bool {
    match (page, node) {
        (Value::Number(page), Value::Number(node)) => {
            let time = |value: &serde_json::Number| value.as_u64().is_some_and(|ms| ms > 1 << 40);
            time(page) && time(node)
        }
        (Value::String(page), Value::String(node)) => plain(page) == plain(node),
        _ => false,
    }
}

/// `text` with `T` for each time in it and `#` for each long run of letters.
fn plain(text: &str) -> String {
    let word = |sign: char| sign.is_ascii_alphanumeric() || sign == '_' || sign == '-';
    let mut plain = String::new();
    for part in text.split_inclusive(|sign: char| !word(sign)) {
        let run = part.trim_end_matches(|sign: char| !word(sign));
        let rest = part.strip_prefix(run).unwrap_or_default();
        let run = without_times(run);
        plain.push_str(if run.len() >= 20 { "#" } else { &run });
        plain.push_str(rest);
    }
    plain
}

fn without_times(run: &str) -> String {
    run.split('-')
        .map(|part| {
            let time = part.len() == 13 && part.bytes().all(|sign| sign.is_ascii_digit());
            if time { "T" } else { part }
        })
        .collect::<Vec<_>>()
        .join("-")
}

#[test]
fn an_answer_may_differ_in_times_and_tokens_only() -> TestResult {
    let mut renamed = Renamed::default();
    let page = shown("{\"lease_token\": \"w1:1798149492928:1\", \"fencing_token\": 1, ...}\n")?
        .ok_or("no answer")?;
    let node = serde_json::json!({
        "lease_token": "w1:1798149500000:1", "fencing_token": 1, "state": "running"
    });
    renamed.compare(&page, &node, "")?;
    let command = serde_json::json!(["FLOW.COMPLETE", "job-1", "w1:1798149492928:1"]);
    assert_eq!(
        renamed.apply(&command),
        serde_json::json!(["FLOW.COMPLETE", "job-1", "w1:1798149500000:1"])
    );
    for (page, node) in [
        ("{\"a\": 1}", serde_json::json!({ "a": 2 })),
        ("{\"a\": 1}", serde_json::json!({ "a": 1, "b": 1 })),
        ("{\"a\": 1, ...}", serde_json::json!({ "b": 1 })),
        ("[1, 2]", serde_json::json!([1])),
        (
            "\"w1:1798149492928:1\"",
            serde_json::json!("w2:1798149492928:1"),
        ),
    ] {
        let page = shown(page)?.ok_or("no answer")?;
        assert!(renamed.compare(&page, &node, "").is_err(), "{page} {node}");
    }
    Ok(())
}
