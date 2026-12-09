//! `env!` of a Cargo package constant (`CARGO_PKG_*`, named by a literal)
//! is reviewed runtime code: it is fixed when the crate compiles and reads
//! nothing at run time, so the binary can name its version. Any other
//! `env!` reads the build machine's environment, and `option_env!` too.

use super::super::{CheckResult, source_check};

#[test]
fn a_package_constant_is_approved() -> CheckResult<()> {
    let source = r#"
fn version() -> String {
    format!("ferricstore2 {}", env!("CARGO_PKG_VERSION"))
}
"#;
    assert_eq!(
        source_check("wf-node", "settings", source)?,
        Vec::<String>::new()
    );
    Ok(())
}

#[test]
fn any_other_build_environment_read_is_unreviewed() -> CheckResult<()> {
    for source in [
        "fn other() -> &'static str { env!(\"HOME\") }",
        "fn named() -> &'static str { env!(NAME) }",
        "fn hinted() -> &'static str { env!(\"CARGO_PKG_NAME\", \"a hint\") }",
        "fn optional() -> Option<&'static str> { option_env!(\"CARGO_PKG_VERSION\") }",
        "fn bare() -> &'static str { env!() }",
    ] {
        let failures = source_check("wf-node", "settings", source)?;
        assert!(
            failures
                .iter()
                .any(|failure| failure.contains("unreviewed runtime macro")
                    || failure.contains("uninspectable approved expression macro")),
            "{source}: {failures:?}"
        );
    }
    Ok(())
}
