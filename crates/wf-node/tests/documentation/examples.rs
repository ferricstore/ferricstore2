//! Every example of the guides, each page against a node of its own.

use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;

use super::node::Node;
use super::transcript::{Renamed, Step, steps};
use super::{TestResult, name, pages};

/// How long what a page waits for may take on a busy machine.
const PATIENCE: Duration = Duration::from_secs(30);

/// Whether `command`, which the node answered with `got`, can be asked again as
/// if it never was: it only reads, or the node did nothing for it. One that did
/// something else than the page shows is wrong at once.
fn changed_nothing(command: &Value, got: &Value) -> bool {
    let name = command.get(0).and_then(Value::as_str);
    matches!(name, Some("FLOW.GET" | "FLOW.ARCHIVE.GET"))
        || got.as_array().is_some_and(Vec::is_empty)
        || got.get("error").is_some()
}

/// Runs a page's examples in their order: how many commands there were, and
/// what was wrong. What a page waits for may come later than it says, so the
/// command after a wait is asked again while it changes nothing and its answer
/// is not the one the page shows.
fn run(page: &str) -> TestResult<(usize, Vec<String>)> {
    let node = Node::start()?;
    let mut renamed = Renamed::default();
    let mut commands = 0_usize;
    let mut wrong = Vec::new();
    let mut patient = false;
    for step in steps(page)? {
        let (command, answer) = match step {
            Step::Wait(time) => {
                thread::sleep(time);
                patient = true;
                continue;
            }
            Step::Ask { command, answer } => (command, answer),
        };
        commands = commands.saturating_add(1);
        let waits = patient && answer.is_some();
        let until = Instant::now() + if waits { PATIENCE } else { Duration::ZERO };
        patient = false;
        let asked = renamed.apply(&command);
        loop {
            let got = node.ask(&asked)?;
            let found = match &answer {
                Some(answer) => renamed.compare(answer, &got, ""),
                None => Err("no answer under it".to_owned()),
            };
            let Err(difference) = found else {
                break;
            };
            if Instant::now() >= until || !changed_nothing(&command, &got) {
                wrong.push(format!("> {command}\n  {difference}\n  the node: {got}"));
                break;
            }
            thread::sleep(Duration::from_millis(50));
        }
    }
    Ok((commands, wrong))
}

#[test]
fn every_example_answers_what_its_page_shows() -> TestResult {
    let mut with_examples = pages("docs")?;
    with_examples.extend(pages("docs/commands")?);
    with_examples.retain(|(_, text)| text.contains("\n```fs\n"));
    assert!(with_examples.len() >= 14, "{} pages", with_examples.len());
    let ran = thread::scope(|scope| {
        let running: Vec<_> = with_examples
            .iter()
            .map(|(path, text)| {
                let page = scope.spawn(|| run(text).map_err(|error| error.to_string()));
                (path, page)
            })
            .collect();
        running
            .into_iter()
            .map(|(path, page)| (name(path), page.join()))
            .collect::<Vec<_>>()
    });
    let mut all = 0_usize;
    let mut wrong = Vec::new();
    for (page, ran) in ran {
        let (commands, found) = ran.map_err(|_| format!("{page}: the runner panicked"))??;
        all = all.saturating_add(commands);
        wrong.extend(found.into_iter().map(|found| format!("{page}: {found}")));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
    assert!(all >= 280, "{all} commands");
    Ok(())
}
