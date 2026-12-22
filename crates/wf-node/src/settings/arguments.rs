//! The command line: `--version` (`-V`) and `--help` (`-h`) are answered
//! before any setting is read, so a node that would not start still names
//! itself; `restore` and `backup` work on a backup (ADR-049); every other flag takes a value, the setting `FLAGS` names for it.

use std::fmt::Write as _;

use super::FLAGS;

/// What the command line asks of the binary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Asked {
    /// Run the node with these settings over the environment's.
    Run(Vec<(&'static str, String)>),
    /// Print this and exit: the version or the usage.
    Print(String),
    /// Do this with a backup and exit (ADR-049).
    Do(super::Verb),
}

/// What `arguments`, the command line after the binary's name, ask.
///
/// # Errors
/// A flag with no value after it, a flag or command the binary does not
/// know, or a command without what it needs.
pub fn command_line(arguments: &[String]) -> Result<Asked, String> {
    for argument in arguments {
        match argument.as_str() {
            "--version" | "-V" => return Ok(Asked::Print(version())),
            "--help" | "-h" => return Ok(Asked::Print(usage())),
            _ => {}
        }
    }
    if let Some(verb) = super::verbs::verb(arguments)? {
        return Ok(Asked::Do(verb));
    }
    let mut flags = Vec::with_capacity(arguments.len() / 2);
    let mut pairs = arguments.iter();
    while let Some(flag) = pairs.next() {
        let value = pairs
            .next()
            .ok_or_else(|| format!("{flag} needs a value"))?;
        let (_, name) = FLAGS
            .iter()
            .find(|(known, _)| *known == flag)
            .ok_or_else(|| format!("unknown flag {flag}"))?;
        flags.push((*name, value.clone()));
    }
    Ok(Asked::Run(flags))
}

/// The binary's name and version.
fn version() -> String {
    format!("ferricstore2 {}\n", env!("CARGO_PKG_VERSION"))
}

/// Every flag and the setting it sets, generated from `FLAGS`.
fn usage() -> String {
    let mut usage = String::from(
        "Usage: ferricstore2 [--flag value]...\n\n\
         Runs a FerricStore node. Each flag sets the environment setting named\n\
         beside it, and wins over it.\n\n",
    );
    let width = FLAGS.iter().map(|(flag, _)| flag.len()).max().unwrap_or(0);
    for (flag, name) in FLAGS {
        let _written = write!(usage, "  {flag:width$}  {name}");
        usage.push('\n');
    }
    let _written = write!(
        usage,
        "  {:width$}  print the version and exit\n  {:width$}  print this and exit\n",
        "-V, --version", "-h, --help"
    );
    usage.push('\n');
    usage.push_str(super::verbs::USAGE);
    usage
}
