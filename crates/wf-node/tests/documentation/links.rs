//! No link of the documentation leads nowhere.

use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};

use super::{TestResult, name, pages, prose};

/// The anchor GitHub gives a heading.
pub(super) fn anchor(heading: &str) -> String {
    let text = heading.split('[').fold(String::new(), |text, part| {
        // A link in a heading counts with its text only.
        match part.split_once("](") {
            Some((shown, rest)) => {
                text + shown + rest.split_once(')').map_or("", |(_, after)| after)
            }
            None => text + part,
        }
    });
    text.to_lowercase()
        .chars()
        .filter(|sign| sign.is_alphanumeric() || matches!(sign, '_' | '-' | ' '))
        .map(|sign| if sign == ' ' { '-' } else { sign })
        .collect()
}

/// The anchors of a page, a second heading of one name numbered.
fn anchors(page: &str) -> Vec<String> {
    let mut seen: HashMap<String, usize> = HashMap::new();
    prose(page)
        .lines()
        .filter(|line| line.starts_with('#'))
        .map(|line| {
            let anchor = anchor(line.trim_start_matches('#').trim());
            let times = seen.entry(anchor.clone()).or_insert(0);
            *times = times.saturating_add(1);
            match times.saturating_sub(1) {
                0 => anchor,
                times => format!("{anchor}-{times}"),
            }
        })
        .collect()
}

/// `path` without its `..`, so that one file has one name.
fn normal(path: &Path) -> PathBuf {
    path.components().fold(PathBuf::new(), |mut whole, part| {
        if part == Component::ParentDir && whole.file_name().is_some() {
            whole.pop();
        } else {
            whole.push(part);
        }
        whole
    })
}

#[test]
fn every_link_leads_somewhere() -> TestResult {
    let mut all = Vec::new();
    for directory in [".", "deploy", "docs", "docs/commands", "docs/transports"] {
        all.extend(pages(directory)?);
    }
    let known: HashMap<PathBuf, Vec<String>> = all
        .iter()
        .map(|(path, text)| (normal(path), anchors(text)))
        .collect();
    let mut links = 0_usize;
    let mut broken = Vec::new();
    for (path, text) in &all {
        for rest in prose(text).split("](").skip(1) {
            let link = rest.split([')', ' ']).next().unwrap_or_default();
            if link.contains("://") || link.starts_with("mailto:") {
                continue;
            }
            links = links.saturating_add(1);
            let (file, anchor) = link.split_once('#').unwrap_or((link, ""));
            let to = match (file, path.parent()) {
                ("", _) | (_, None) => normal(path),
                (file, Some(directory)) => normal(&directory.join(file)),
            };
            let there = match known.get(&to) {
                Some(anchors) => anchor.is_empty() || anchors.iter().any(|one| one == anchor),
                None => to.exists(),
            };
            if !there {
                broken.push(format!("{}: {link}", name(path)));
            }
        }
    }
    assert!(broken.is_empty(), "{}", broken.join("\n"));
    assert!(links >= 1_000, "{links} links");
    Ok(())
}

#[test]
fn a_heading_has_the_anchor_git_hub_gives_it() {
    for (heading, expected) in [
        ("FLOW.VALUE.PUT", "flowvalueput"),
        ("The `_MANY` commands", "the-_many-commands"),
        ("Is it safe to send again?", "is-it-safe-to-send-again"),
        ("See [the page](page.md) first", "see-the-page-first"),
    ] {
        assert_eq!(anchor(heading), expected);
    }
}
