//! The guides under `docs/` hold: each example runs against a node and
//! answers what its page shows, every command and every setting has its
//! place, each option a table names is one the node knows, and no link
//! leads nowhere.

#![forbid(unsafe_code)]

use std::path::{Path, PathBuf};

mod coverage;
mod examples;
mod links;
mod node;
mod store;
mod transcript;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// The repository's root.
fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// The Markdown files of `directory`, by name, each with its text.
fn pages(directory: &str) -> TestResult<Vec<(PathBuf, String)>> {
    let mut pages = Vec::new();
    for entry in std::fs::read_dir(root().join(directory))? {
        let path = entry?.path();
        if path.extension().is_some_and(|kind| kind == "md") {
            let text = std::fs::read_to_string(&path)?;
            pages.push((path, text));
        }
    }
    pages.sort();
    Ok(pages)
}

/// The page's file name, for a failure's text.
fn name(path: &Path) -> String {
    path.file_name()
        .map_or_else(String::new, |name| name.to_string_lossy().into_owned())
}

/// `text` without its code blocks.
fn prose(text: &str) -> String {
    let mut inside = false;
    text.lines()
        .filter(|line| {
            let fence = line.starts_with("```");
            inside ^= fence;
            !inside && !fence
        })
        .fold(String::new(), |all, line| all + line + "\n")
}
