//! ADR-031: `tracing`'s event macros, named in full, are reviewed runtime
//! code; their fields and format arguments are inspected as other approved
//! macros' arguments are, so an event cannot hide an effect.

use super::super::{CheckResult, source_check};

#[test]
fn tracing_events_named_in_full_are_approved() -> CheckResult<()> {
    let source = r#"
fn logs(port: u16, peer: &str, error: &str) {
    tracing::info!("serving on port {port}");
    tracing::warn!("ACL auto-save failed: {error}");
    tracing::debug!(port = 1, ?peer, %error, "message {}", port);
    tracing::error!(target: "openraft::core", "a storage error");
    tracing::trace!(port, "no message arguments");
}
"#;
    assert_eq!(
        source_check("wf-node", "supervision", source)?,
        Vec::<String>::new()
    );
    Ok(())
}

#[test]
fn an_event_cannot_hide_an_effect_or_come_from_elsewhere() -> CheckResult<()> {
    for (source, diagnosis) in [
        (
            "fn hidden() { tracing::info!(\"{}\", std::fs::read(\"x\").is_ok()); }",
            "filesystem effects belong to an approved storage package",
        ),
        (
            "fn hidden() { tracing::warn!(read = ?std::fs::read(\"x\"), \"x\"); }",
            "filesystem effects belong to an approved storage package",
        ),
        (
            "fn bare() { info!(\"x\"); }",
            "unreviewed runtime macro/generated code requires an audit gate",
        ),
        (
            "fn other() { log::info!(\"x\"); }",
            "unreviewed runtime macro/generated code requires an audit gate",
        ),
        (
            "fn raw() { tracing::event!(tracing::Level::INFO, \"x\"); }",
            "unreviewed runtime macro/generated code requires an audit gate",
        ),
        (
            "fn malformed() { tracing::info!(target: ; \"x\"); }",
            "uninspectable approved expression macro",
        ),
    ] {
        let failures = source_check("wf-node", "supervision", source)?;
        assert!(
            failures.iter().any(|failure| failure.contains(diagnosis)),
            "{source}: {failures:?}"
        );
    }
    Ok(())
}
