//! Three members of a group, each a process of its own.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};

use wf_test_support::ports::loopback;

use super::http::http_port;
use super::{TestResult, serving, started};

/// The members of a running group, killed at once when dropped.
pub(super) struct Members {
    root: PathBuf,
    children: BTreeMap<u8, Child>,
    /// Each member's port for clients and for the others, by its id.
    ports: BTreeMap<u8, (u16, u16)>,
    /// Each member's HTTP port, by its id.
    pub(super) http: BTreeMap<u8, u16>,
}

impl Members {
    /// The port of member `id` for clients of the native protocol.
    pub(super) fn native(&self, id: u8) -> TestResult<u16> {
        Ok(self.ports.get(&id).ok_or("not a member")?.0)
    }

    /// Starts member `id` with `settings`, on its directory.
    pub(super) fn start(&mut self, id: u8, settings: Vec<(&'static str, String)>) -> TestResult {
        let nodes: Vec<String> = self
            .ports
            .values()
            .map(|(native, peer)| format!("127.0.0.1:{native}:{peer}"))
            .collect();
        let (native, peer) = self.ports.get(&id).ok_or("not a member")?;
        let mut node = Command::new(env!("CARGO_BIN_EXE_ferricstore2"));
        node.args(["--port", &native.to_string()])
            .args(["--peer-port", &peer.to_string()])
            .args(["--shards", "2", "--discovery", "static"])
            .args(["--cluster-nodes", &nodes.join(",")])
            .args(["--node-id", &id.to_string()])
            .env("FERRICSTORE_STOP_WITH_STDIN", "true")
            .env("FERRICSTORE_HTTP_ENABLED", "true")
            .env("FERRICSTORE_HTTP_PORT", "0")
            .envs(settings);
        let (child, line) = serving(node, &self.root.join(id.to_string()))?;
        self.children.insert(id, child);
        self.http
            .insert(id, http_port(&line).ok_or("no HTTP port")?);
        Ok(())
    }

    /// Kills member `id`.
    pub(super) fn kill(&mut self, id: u8) -> TestResult {
        let mut child = self.children.remove(&id).ok_or("not running")?;
        child.kill()?;
        child.wait()?;
        Ok(())
    }
}

impl Drop for Members {
    fn drop(&mut self) {
        for child in self.children.values_mut() {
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
        let mut members = Members {
            root: root.to_path_buf(),
            children: BTreeMap::new(),
            ports,
            http: BTreeMap::new(),
        };
        for id in order {
            members.start(id, settings(id))?;
        }
        Ok(members)
    })
}
