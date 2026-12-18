//! The console's files (ADR-038), built into the binary from the
//! `assets` directory beside this module. This is the one module that
//! embeds files (`architecture/policy.toml`, `embedded_file_modules`).

/// Each file by the name it is served under.
const FILES: [(&str, &str); 20] = [
    ("console.html", include_str!("assets/console.html")),
    ("console.css", include_str!("assets/console.css")),
    ("mark.svg", include_str!("assets/mark.svg")),
    ("main.mjs", include_str!("assets/main.mjs")),
    ("app.mjs", include_str!("assets/app.mjs")),
    ("actions.mjs", include_str!("assets/actions.mjs")),
    ("api.mjs", include_str!("assets/api.mjs")),
    ("codec.mjs", include_str!("assets/codec.mjs")),
    ("dom.mjs", include_str!("assets/dom.mjs")),
    ("format.mjs", include_str!("assets/format.mjs")),
    ("memory.mjs", include_str!("assets/memory.mjs")),
    ("model.mjs", include_str!("assets/model.mjs")),
    ("views/act.mjs", include_str!("assets/views/act.mjs")),
    ("views/flow.mjs", include_str!("assets/views/flow.mjs")),
    (
        "views/flow-actions.mjs",
        include_str!("assets/views/flow-actions.mjs"),
    ),
    (
        "views/governance.mjs",
        include_str!("assets/views/governance.mjs"),
    ),
    (
        "views/overview.mjs",
        include_str!("assets/views/overview.mjs"),
    ),
    ("views/parts.mjs", include_str!("assets/views/parts.mjs")),
    ("views/query.mjs", include_str!("assets/views/query.mjs")),
    (
        "views/schedules.mjs",
        include_str!("assets/views/schedules.mjs"),
    ),
];

/// The text of the file `name`.
pub(super) fn file(name: &str) -> Option<&'static str> {
    FILES
        .iter()
        .find(|(served, _)| *served == name)
        .map(|(_, text)| *text)
}

/// Every file's name.
#[cfg(test)]
pub(super) fn names() -> impl Iterator<Item = &'static str> {
    FILES.iter().map(|(name, _)| *name)
}
