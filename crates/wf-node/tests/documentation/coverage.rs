//! The guides leave out no command and no setting, and name none that is
//! not there.

use serde_json::{Map, Value, json};
use wf_node::settings::FLAGS;
use wf_wire::operation::{COMMAND_EXEC, command_name};

use super::links::anchor;
use super::node::Node;
use super::{TestResult, name, pages, prose, root};

/// Every command with an opcode, but the one that carries the others.
fn commands() -> Vec<(&'static str, u16)> {
    (0..=u16::MAX)
        .filter(|code| *code != COMMAND_EXEC)
        .filter_map(|code| command_name(code).map(|name| (name, code)))
        .collect()
}

/// The cells of a table's row.
fn cells(row: &str) -> Vec<&str> {
    row.trim_matches('|').split(" | ").map(str::trim).collect()
}

/// The names between backticks in `cell`.
fn quoted(cell: &str) -> impl Iterator<Item = &str> {
    cell.split('`').skip(1).step_by(2)
}

#[test]
fn every_command_has_its_section_and_its_opcode() -> TestResult {
    let overview = std::fs::read_to_string(root().join("docs/commands/README.md"))?;
    let commands_pages = pages("docs/commands")?;
    let all = commands();
    assert!(all.len() >= 70, "{} commands", all.len());
    for (command, code) in all {
        let page = commands_pages
            .iter()
            .find(|(_, text)| {
                text.lines().any(|line| {
                    line.trim_start_matches('#').trim_start() == command && line.starts_with('#')
                })
            })
            .ok_or_else(|| format!("{command} has no section in docs/commands"))?;
        let row = format!(
            "| [`{command}`]({}#{}) | {code} |",
            name(&page.0),
            anchor(command)
        );
        assert!(
            overview.contains(&row),
            "docs/commands/README.md has no {row}"
        );
    }
    Ok(())
}

#[test]
fn every_setting_has_its_row() -> TestResult {
    let page = std::fs::read_to_string(root().join("docs/configuration.md"))?;
    let mut listed: Vec<String> = page
        .lines()
        .filter(|line| line.starts_with("| `--"))
        .map(|line| {
            cells(line)
                .into_iter()
                .take(2)
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect();
    let mut known: Vec<String> = FLAGS
        .iter()
        .map(|(flag, variable)| format!("`{flag}` `{variable}`"))
        .collect();
    listed.sort();
    known.sort();
    assert_eq!(listed, known);
    Ok(())
}

/// The typed options that the tables of `page` name, each with the command
/// whose section it is in.
fn typed_options(page: &str) -> Vec<(String, String)> {
    let mut options = Vec::new();
    let mut section = String::new();
    let mut column = None;
    for line in prose(page).lines() {
        if line.starts_with('#') {
            line.trim_start_matches('#').trim().clone_into(&mut section);
        }
        if !line.starts_with('|') {
            column = None;
            continue;
        }
        let row = cells(line);
        match column {
            None => column = Some(row.iter().position(|cell| *cell == "Typed name")),
            Some(None) => {}
            Some(Some(index)) => {
                let cell = row.get(index).copied().unwrap_or_default();
                options.extend(quoted(cell).map(|option| (section.clone(), option.to_owned())));
            }
        }
    }
    options
}

#[test]
fn every_option_a_table_names_is_one_the_node_knows() -> TestResult {
    let node = Node::start()?;
    let codes = commands();
    let mut asked = 0_usize;
    for (path, text) in pages("docs/commands")? {
        for (section, option) in typed_options(&text) {
            // A part of an option (`retry.backoff.kind`) is asked for whole.
            let whole = option.split('.').next().unwrap_or_default();
            let (command, code) = codes
                .iter()
                .find(|(command, _)| *command == section)
                .copied()
                .unwrap_or(("FLOW.CREATE", 0x0201));
            let payload: Map<String, Value> = [(whole.to_owned(), json!(1))].into_iter().collect();
            let answer = node.ask(&json!({
                "command": command, "opcode": code, "payload": payload
            }))?;
            let refusal = answer.to_string();
            assert!(
                !refusal.contains("unknown flow option")
                    && !refusal.contains("policy has no option"),
                "{}, {section}: {option}: {refusal}",
                name(&path)
            );
            asked = asked.saturating_add(1);
        }
    }
    assert!(asked >= 250, "{asked} options");
    Ok(())
}
