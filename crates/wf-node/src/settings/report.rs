//! The settings a node does not read, named at start.

use std::collections::BTreeMap;
use std::io::Write;

/// Names on standard error the `FERRICSTORE_*` settings the node does not
/// read, as an Elixir node's configuration carried over may hold.
pub fn report_ignored(settings: &BTreeMap<String, String>) {
    let ignored = super::ignored(settings);
    if ignored.is_empty() {
        return;
    }
    let mut stderr = std::io::stderr();
    // A failure to warn does not stop the node.
    let _reported = write!(
        stderr,
        "ferricstore2: these settings are not read by this node: {}",
        ignored.join(", ")
    )
    .and_then(|()| stderr.write_all(b"\n"));
}
