//! Three members of a group, each a process of its own.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::{Child, Command};

use wf_test_support::ports::loopback;

use super::http::http_port;
use super::{TestResult, serving, started};

/// The members of a running group, killed at once when dropped.
pub(super) struct Members {
    children: Vec<Child>,
    /// Each member's HTTP port, by its id.
    pub(super) http: BTreeMap<u8, u16>,
}

impl Drop for Members {
    fn drop(&mut self) {
        for child in &mut self.children {
            let _killed = child.kill();
            let _waited = child.wait();
        }
    }
}

/// Starts members 1 to 3 in `order`, each on the directory of `root` that its
/// id names and with `settings` of it.
pub(super) fn members(
    root: &Path,
    order: [u8; 3],
    settings: impl Fn(u8) -> Vec<(&'static str, String)>,
) -> TestResult<Members> {
    started(|| {
        let mut ports = BTreeMap::new();
        for id in 1..=3 {
            ports.insert(id, (loopback()?.port(), loopback()?.port()));
        }
        let nodes: Vec<String> = ports
            .values()
            .map(|(native, peer)| format!("127.0.0.1:{native}:{peer}"))
            .collect();
        let mut members = Members {
            children: Vec::new(),
            http: BTreeMap::new(),
        };
        for id in order {
            let (native, peer) = ports.get(&id).ok_or("not a member")?;
            let mut node = Command::new(env!("CARGO_BIN_EXE_ferricstore2"));
            node.args(["--port", &native.to_string()])
                .args(["--peer-port", &peer.to_string()])
                .args(["--shards", "2", "--discovery", "static"])
                .args(["--cluster-nodes", &nodes.join(",")])
                .args(["--node-id", &id.to_string()])
                .env("FERRICSTORE_STOP_WITH_STDIN", "true")
                .env("FERRICSTORE_HTTP_ENABLED", "true")
                .env("FERRICSTORE_HTTP_PORT", "0")
                .envs(settings(id));
            let (child, line) = serving(node, &root.join(id.to_string()))?;
            members.children.push(child);
            let port = http_port(&line).ok_or("no HTTP port")?;
            members.http.insert(id, port);
        }
        Ok(members)
    })
}
