//! `include_str!` of a file beside its module (ADR-038) is reviewed
//! runtime code in the modules the policy names: the console's pages are
//! built into the binary this way. Its path is one literal that stays
//! under the module's own directory, so a build reads no other file. In
//! any other module it stays unreviewed, as `include_bytes!` and
//! `include!` do everywhere.

use super::super::CheckResult;
use super::{Policy, check_with, has, real_policy_text};

const UNREVIEWED: &str = "unreviewed runtime macro/generated code requires an audit gate";
const ESCAPES: &str = "an embedded file's path stays under its module's directory";
const UNINSPECTABLE: &str = "uninspectable approved expression macro";

/// The real policy with `owners` as the modules that may embed files.
fn policy_with(owners: &str) -> CheckResult<Policy> {
    let text = real_policy_text()?
        .lines()
        .map(|line| {
            if line.starts_with("embedded_file_modules") {
                format!("embedded_file_modules = {owners}")
            } else {
                line.to_owned()
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    Policy::parse(&text)
}

#[test]
fn a_file_beside_its_module_is_embedded_where_the_policy_says() -> CheckResult<()> {
    let policy = policy_with("[\"wf-api-http::console::assets\"]")?;
    for source in [
        "const PAGE: &str = include_str!(\"assets/console.html\");",
        "fn script() -> &'static str { include_str!(\"assets/views/flow.mjs\") }",
        "const STYLE: &str = include_str!(\"console.css\");",
    ] {
        let findings = check_with(&policy, "wf-api-http", "console::assets", source, false)?;
        assert_eq!(findings, Vec::<String>::new(), "{source}");
    }
    Ok(())
}

#[test]
fn any_other_module_embeds_nothing() -> CheckResult<()> {
    let source = "const PAGE: &str = include_str!(\"assets/console.html\");";
    let policy = policy_with("[\"wf-api-http::console::assets\"]")?;
    for (package, module) in [
        ("wf-api-http", "console"),
        ("wf-api-http", "server"),
        ("wf-node", "settings"),
        ("wf-domain", "workflow"),
    ] {
        let findings = check_with(&policy, package, module, source, false)?;
        assert!(
            has(&findings, UNREVIEWED),
            "{package}::{module}: {findings:?}"
        );
    }
    let nobody = policy_with("[]")?;
    assert_eq!(nobody.embedded_file_modules, Vec::<String>::new());
    let findings = check_with(&nobody, "wf-api-http", "console::assets", source, false)?;
    assert!(has(&findings, UNREVIEWED), "{findings:?}");
    Ok(())
}

#[test]
fn an_embedded_path_stays_under_its_module() -> CheckResult<()> {
    let policy = policy_with("[\"wf-api-http::console::assets\"]")?;
    for path in [
        "../secret.txt",
        "assets/../../Cargo.toml",
        "/etc/passwd",
        "assets//console.html",
        "./console.html",
        "assets\\\\console.html",
        "",
    ] {
        let source = format!("const FILE: &str = include_str!(\"{path}\");");
        let findings = check_with(&policy, "wf-api-http", "console::assets", &source, false)?;
        assert!(has(&findings, ESCAPES), "{path}: {findings:?}");
    }
    for source in [
        "const FILE: &str = include_str!(NAME);",
        "const FILE: &str = include_str!(concat!(\"assets/\", \"x\"));",
        "const FILE: &str = include_str!(\"assets/a\", \"assets/b\");",
        "const FILE: &str = include_str!();",
    ] {
        let findings = check_with(&policy, "wf-api-http", "console::assets", source, false)?;
        assert!(
            has(&findings, UNINSPECTABLE) || has(&findings, UNREVIEWED),
            "{source}: {findings:?}"
        );
    }
    Ok(())
}

#[test]
fn bytes_and_source_are_not_embedded_anywhere() -> CheckResult<()> {
    let policy = policy_with("[\"wf-api-http::console::assets\"]")?;
    for source in [
        "const ICON: &[u8] = include_bytes!(\"assets/icon.png\");",
        "include!(\"assets/generated.rs\");",
    ] {
        let findings = check_with(&policy, "wf-api-http", "console::assets", source, false)?;
        assert!(has(&findings, UNREVIEWED), "{source}: {findings:?}");
    }
    Ok(())
}
