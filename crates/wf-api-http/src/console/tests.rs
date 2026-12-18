//! The console's files and where they are served.

use std::collections::BTreeSet;

use super::{answer, assets, kind, operations};

#[test]
fn every_file_has_a_name_of_its_own_and_a_content_type() {
    let names: Vec<&str> = assets::names().collect();
    let unique: BTreeSet<&str> = names.iter().copied().collect();
    assert_eq!(unique.len(), names.len(), "{names:?}");
    for name in names {
        assert!(kind(name).is_some(), "{name} has no content type");
        assert!(
            assets::file(name).is_some_and(|text| !text.is_empty()),
            "{name} is empty"
        );
    }
}

#[test]
fn only_paths_under_the_console_are_its_own() {
    for path in ["/v1/commands", "/health", "/consolex", "/", "console"] {
        assert_eq!(answer(path, true), None, "{path}");
    }
    for path in ["/console", "/console/", "/console/console.css"] {
        assert_eq!(
            answer(path, true).map(|reply| reply.status),
            Some(200),
            "{path}"
        );
        assert_eq!(
            answer(path, false).map(|reply| reply.status),
            Some(405),
            "{path}"
        );
    }
    for path in ["/console/nope.css", "/console/console.html", "/console/x"] {
        assert_eq!(
            answer(path, true).map(|reply| reply.status),
            Some(404),
            "{path}"
        );
        // What is not there is not there for any method.
        assert_eq!(
            answer(path, false).map(|reply| reply.status),
            Some(404),
            "{path}"
        );
    }
}

#[test]
fn the_operations_are_one_json_object_of_names_and_codes() {
    let text = operations();
    assert!(text.starts_with("{\"") && text.ends_with('}'), "{text}");
    assert!(text.contains("\"FLOW.GET\":514"), "{text}");
    assert!(text.contains("\"CLUSTER.ROLE\":779"), "{text}");
    assert!(!text.contains(",}") && !text.contains("{,"), "{text}");
}
