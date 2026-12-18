//! The console's files (ADR-038): served under `/console` only when the
//! listener is told to, with the headers that keep the page to its own
//! origin. The page is static: it names every file it loads, and each is
//! served from the binary.

use std::collections::BTreeSet;

use wf_api_http::server::Settings;

use super::client::Client;
use super::{Running, TestResult};

const POLICY: &str = "default-src 'none'; script-src 'self'; style-src 'self'; \
    connect-src 'self'; img-src 'self'; base-uri 'none'; form-action 'none'; \
    frame-ancestors 'none'";

fn console() -> TestResult<Running> {
    Running::start(Settings {
        console: true,
        ..Settings::default()
    })
}

/// The text between each `open` and the next `close` in `text`.
fn between<'a>(text: &'a str, open: &str, close: char) -> Vec<&'a str> {
    text.split(open)
        .skip(1)
        .filter_map(|rest| rest.split(close).next())
        .collect()
}

/// `name` as the file `from` names it: a path under `/console`.
fn resolved(from: &str, name: &str) -> String {
    if let Some(absolute) = name.strip_prefix("/console/") {
        return absolute.to_owned();
    }
    let mut parts: Vec<&str> = from.split('/').collect();
    parts.pop();
    for part in name.split('/') {
        match part {
            "." => {}
            ".." => {
                parts.pop();
            }
            part => parts.push(part),
        }
    }
    parts.join("/")
}

/// The modules `script` imports, as it names them.
fn imports(script: &str) -> Vec<&str> {
    let mut names = Vec::new();
    for quote in ['"', '\''] {
        for open in [format!(" from {quote}"), format!("import {quote}")] {
            names.extend(between(script, &open, quote));
        }
    }
    names
}

#[test]
fn the_console_is_not_served_unless_asked_for() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    for path in ["/console", "/console/", "/console/console.css"] {
        let answer = client.request("GET", path, &[], b"")?;
        assert_eq!(
            (answer.status, answer.text().as_str()),
            (404, r#"{"error":{"code":"not_found"}}"#),
            "{path}"
        );
    }
    Ok(())
}

#[test]
fn the_page_is_served_with_the_headers_that_keep_it_to_its_origin() -> TestResult {
    let running = console()?;
    let mut client = running.client()?;
    for path in ["/console", "/console/"] {
        // No credentials: the page signs in by itself.
        let answer = client.request("GET", path, &[], b"")?;
        assert_eq!(answer.status, 200, "{path}");
        assert_eq!(
            answer.header("content-type"),
            Some("text/html; charset=utf-8")
        );
        for (name, value) in [
            ("content-security-policy", POLICY),
            ("x-frame-options", "DENY"),
            ("x-content-type-options", "nosniff"),
            ("referrer-policy", "no-referrer"),
            ("cross-origin-opener-policy", "same-origin"),
            ("cross-origin-resource-policy", "same-origin"),
            ("cache-control", "no-cache"),
        ] {
            assert_eq!(answer.header(name), Some(value), "{path}: {name}");
        }
        assert!(answer.text().starts_with("<!doctype html>"), "{path}");
    }
    // `HEAD` answers the same head and no body.
    let answer = client.request("HEAD", "/console", &[], b"")?;
    assert_eq!((answer.status, answer.body.len()), (200, 0));
    Ok(())
}

#[test]
fn the_page_carries_no_script_or_style_of_its_own() -> TestResult {
    let running = console()?;
    let answer = running.client()?.request("GET", "/console", &[], b"")?;
    assert_eq!(answer.status, 200);
    let page = answer.text();
    assert!(page.contains("<script"), "{page}");
    // Every script is a file; nothing runs from the page's own text.
    for tag in between(&page, "<script", '>') {
        assert!(tag.contains(" src=\"/console/"), "inline script: {tag}");
    }
    assert!(!page.contains("<style"), "inline style sheet");
    assert!(!page.contains(" style=\""), "inline style");
    assert!(!page.contains("javascript:"), "script URL");
    let handlers: Vec<&str> = between(&page, " on", '=')
        .into_iter()
        .filter(|name| !name.is_empty() && name.chars().all(|c| c.is_ascii_lowercase()))
        .collect();
    assert_eq!(handlers, Vec::<&str>::new(), "inline event handlers");
    // Nothing comes from another origin.
    for url in between(&page, "src=\"", '"')
        .into_iter()
        .chain(between(&page, "href=\"", '"'))
    {
        assert!(
            url.starts_with("/console/") || url.starts_with('#'),
            "{url}"
        );
    }
    Ok(())
}

/// The ending of the file `name`, which says what it holds.
fn ending(name: &str) -> &str {
    name.rsplit_once('.').map_or("", |(_, ending)| ending)
}

/// Fetches `name` and gives its text, checked against its kind.
fn fetched(client: &mut Client, name: &str) -> TestResult<String> {
    let answer = client.request("GET", &format!("/console/{name}"), &[], b"")?;
    assert_eq!(answer.status, 200, "{name}");
    let kind = match ending(name) {
        "mjs" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" => "application/json; charset=utf-8",
        "svg" => "image/svg+xml",
        _ => "unknown",
    };
    assert_eq!(answer.header("content-type"), Some(kind), "{name}");
    assert_eq!(
        answer.header("content-security-policy"),
        Some(POLICY),
        "{name}"
    );
    assert_eq!(
        answer.header("x-content-type-options"),
        Some("nosniff"),
        "{name}"
    );
    Ok(answer.text())
}

#[test]
fn every_file_the_page_names_is_served() -> TestResult {
    let running = console()?;
    let mut client = running.client()?;
    let page = client.request("GET", "/console", &[], b"")?.text();
    let mut waiting: Vec<String> = between(&page, "src=\"/console/", '"')
        .into_iter()
        .chain(between(&page, "href=\"/console/", '"'))
        .map(str::to_owned)
        .collect();
    assert!(waiting.iter().any(|name| ending(name) == "mjs"), "{page}");
    assert!(waiting.iter().any(|name| ending(name) == "css"), "{page}");
    let mut seen = BTreeSet::new();
    while let Some(name) = waiting.pop() {
        if !seen.insert(name.clone()) {
            continue;
        }
        let text = fetched(&mut client, &name)?;
        if ending(&name) != "mjs" {
            continue;
        }
        for import in imports(&text) {
            // A module loads only the console's own files.
            assert!(
                import.starts_with("./") || import.starts_with("../"),
                "{name} imports {import}"
            );
            waiting.push(resolved(&name, import));
        }
        // What a script may not do under the page's policy, or should
        // not: run text as code, or write markup from text.
        for banned in [
            "eval(",
            "new Function",
            "innerHTML",
            "outerHTML",
            "document.write",
        ] {
            assert!(!text.contains(banned), "{name} uses {banned}");
        }
    }
    // The page reaches its entry, its app, every page, what the pages can
    // do, and its look.
    for name in [
        "main.mjs",
        "app.mjs",
        "api.mjs",
        "actions.mjs",
        "codec.mjs",
        "dom.mjs",
        "views/act.mjs",
        "views/overview.mjs",
        "views/query.mjs",
        "views/flow.mjs",
        "views/flow-actions.mjs",
        "views/schedules.mjs",
        "views/governance.mjs",
        "console.css",
        "mark.svg",
    ] {
        assert!(seen.contains(name), "{name} is not reached: {seen:?}");
    }
    Ok(())
}

#[test]
fn the_operations_file_lists_each_typed_command_by_its_opcode() -> TestResult {
    let running = console()?;
    let mut client = running.client()?;
    let listed: serde_json::Value =
        serde_json::from_str(&fetched(&mut client, "operations.json")?)?;
    let listed = listed.as_object().ok_or("not an object")?;
    let mut expected = BTreeSet::new();
    for code in 0_u16..=u16::MAX {
        let name =
            wf_wire::operation::flow_name(code).or_else(|| wf_wire::operation::cluster_name(code));
        if let Some(name) = name {
            expected.insert((name.to_owned(), u64::from(code)));
        }
    }
    let got: BTreeSet<(String, u64)> = listed
        .iter()
        .filter_map(|(name, code)| Some((name.clone(), code.as_u64()?)))
        .collect();
    assert_eq!(got, expected);
    assert_eq!(listed.get("FLOW.GET"), Some(&serde_json::json!(514)));
    Ok(())
}

#[test]
fn the_console_takes_get_and_head_only() -> TestResult {
    let running = console()?;
    let mut client = running.client()?;
    for path in [
        "/console",
        "/console/console.css",
        "/console/operations.json",
    ] {
        let answer = client.request("POST", path, &[], b"")?;
        assert_eq!(answer.status, 405, "{path}");
        assert_eq!(answer.header("allow"), Some("GET, HEAD"), "{path}");
    }
    Ok(())
}

#[test]
fn a_file_the_console_does_not_have_is_not_found() -> TestResult {
    let running = console()?;
    let mut client = running.client()?;
    for path in [
        "/console/nope.mjs",
        "/console/../Cargo.toml",
        "/console//console.css",
        "/console/console.css/",
        "/consolex",
        "/console/assets/console.css",
    ] {
        let answer = client.request("GET", path, &[], b"")?;
        assert_eq!(answer.status, 404, "{path}");
    }
    // The commands route is untouched by the console.
    let answer = client.request("GET", "/v1/commands", &[], b"")?;
    assert_eq!(answer.status, 405);
    Ok(())
}
