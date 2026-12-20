//! Three members of the node binary as child processes (ADR-045), each on
//! loopback ports of its own with its data directory and log; killed,
//! paused, resumed and wiped as the faults ask, and started again, as a
//! service manager starts it, when it stopped by itself. A member stops
//! once its standard input closes, so none outlives the test process.

use std::fs::{self, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use crate::TestResult;
use crate::client;

/// The members of a group.
pub(crate) const MEMBERS: usize = 3;

/// The exit status of a node a lost round stopped (`main.rs`'s
/// `POISONED`), for its supervisor to start it again.
pub(crate) const POISONED: i32 = 75;

/// One member.
struct Member {
    /// Its node id, from 1.
    id: usize,
    dir: PathBuf,
    log: PathBuf,
    native: u16,
    peer: u16,
    http: u16,
    child: Option<Child>,
    paused: bool,
}

/// A group's members.
pub(crate) struct Group {
    /// `--cluster-nodes`, the same for every member.
    nodes: String,
    members: Vec<Member>,
}

impl Group {
    /// Starts three members, each with a directory under `root`.
    pub(crate) fn start(root: &Path) -> TestResult<Self> {
        let mut members = Vec::new();
        for id in 1..=MEMBERS {
            let dir = root.join(format!("m{id}"));
            fs::create_dir_all(&dir)?;
            members.push(Member {
                id,
                dir,
                log: root.join(format!("m{id}.log")),
                native: port()?,
                peer: port()?,
                http: port()?,
                child: None,
                paused: false,
            });
        }
        let nodes: Vec<String> = members
            .iter()
            .map(|member| format!("127.0.0.1:{}:{}", member.native, member.peer))
            .collect();
        let mut group = Self {
            nodes: nodes.join(","),
            members,
        };
        for index in 0..MEMBERS {
            group.restart(index)?;
        }
        Ok(group)
    }

    /// Each member's HTTP port, by index.
    pub(crate) fn http_ports(&self) -> Vec<u16> {
        self.members.iter().map(|member| member.http).collect()
    }

    fn member(&mut self, index: usize) -> TestResult<&mut Member> {
        self.members
            .get_mut(index)
            .ok_or_else(|| format!("no member {index}").into())
    }

    /// Kills the member with `SIGKILL`.
    pub(crate) fn kill(&mut self, index: usize) -> TestResult {
        let member = self.member(index)?;
        if let Some(mut child) = member.child.take() {
            // An exited child has nothing left to kill; the wait reaps it.
            let _killed = child.kill();
            child.wait()?;
        }
        member.paused = false;
        Ok(())
    }

    /// Pauses the member with `SIGSTOP`.
    pub(crate) fn pause(&mut self, index: usize) -> TestResult {
        let member = self.member(index)?;
        if let Some(child) = &member.child {
            signal(child, "STOP")?;
            member.paused = true;
        }
        Ok(())
    }

    /// Resumes a paused member with `SIGCONT`.
    pub(crate) fn resume(&mut self, index: usize) -> TestResult {
        let member = self.member(index)?;
        if let (Some(child), true) = (&member.child, member.paused) {
            signal(child, "CONT")?;
        }
        member.paused = false;
        Ok(())
    }

    /// Kills the member and empties its data directory.
    pub(crate) fn wipe(&mut self, index: usize) -> TestResult {
        self.kill(index)?;
        let member = self.member(index)?;
        fs::remove_dir_all(&member.dir)?;
        fs::create_dir(&member.dir)?;
        Ok(())
    }

    /// Starts the member unless it runs.
    pub(crate) fn restart(&mut self, index: usize) -> TestResult {
        let nodes = self.nodes.clone();
        let member = self.member(index)?;
        if member.child.is_none() {
            member.child = Some(spawn(member, &nodes)?);
        }
        Ok(())
    }

    /// Starts again each member that stopped by itself: its id and status.
    pub(crate) fn restart_stopped(&mut self) -> TestResult<Vec<(usize, ExitStatus)>> {
        let mut stopped = Vec::new();
        for index in 0..MEMBERS {
            let member = self.member(index)?;
            let exited = match &mut member.child {
                Some(child) => child.try_wait()?,
                None => None,
            };
            if let Some(status) = exited {
                member.child = None;
                member.paused = false;
                stopped.push((member.id, status));
                self.restart(index)?;
            }
        }
        Ok(stopped)
    }

    /// Resumes every paused member and starts every member that does not
    /// run: those that stopped by themselves, with their status.
    pub(crate) fn heal(&mut self) -> TestResult<Vec<(usize, ExitStatus)>> {
        for index in 0..MEMBERS {
            self.resume(index)?;
        }
        let stopped = self.restart_stopped()?;
        for index in 0..MEMBERS {
            self.restart(index)?;
        }
        Ok(stopped)
    }

    /// The member that says it leads, if one does.
    pub(crate) fn leader(&self) -> Option<usize> {
        self.members
            .iter()
            .position(|member| !member.paused && client::probe(member.http, "/leader") == Some(200))
    }

    /// Waits up to `limit` for a member that says it leads.
    pub(crate) fn await_leader(&self, limit: Duration) -> Option<usize> {
        let deadline = Instant::now().checked_add(limit)?;
        while Instant::now() < deadline {
            if let Some(leader) = self.leader() {
                return Some(leader);
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        None
    }
}

impl Drop for Group {
    fn drop(&mut self) {
        for member in &mut self.members {
            if let Some(mut child) = member.child.take() {
                let _killed = child.kill();
                let _waited = child.wait();
            }
        }
    }
}

/// A loopback port no other test holds.
fn port() -> io::Result<u16> {
    wf_test_support::ports::loopback().map(|address| address.port())
}

/// Sends `signal` to `child`; safe Rust has no call for it, `kill` does.
fn signal(child: &Child, signal: &str) -> TestResult {
    let status = Command::new("kill")
        .arg(format!("-{signal}"))
        .arg(child.id().to_string())
        .status()?;
    if !status.success() {
        return Err(format!("kill -{signal} failed: {status}").into());
    }
    Ok(())
}

/// Starts `member`, its output appended to its log. It snapshots every
/// 300 entries and keeps 100 behind a snapshot, so a member behind or
/// wiped installs snapshots.
fn spawn(member: &Member, nodes: &str) -> io::Result<Child> {
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&member.log)?;
    let errors = log.try_clone()?;
    Command::new(env!("CARGO_BIN_EXE_ferricstore2"))
        .arg("--data-dir")
        .arg(&member.dir)
        .args(["--port", &member.native.to_string()])
        .args(["--peer-port", &member.peer.to_string()])
        .args(["--shards", "2", "--discovery", "static"])
        .args(["--cluster-nodes", nodes])
        .args(["--node-id", &member.id.to_string()])
        .args(["--snapshot-every", "300", "--keep-logs", "100"])
        .env("FERRICSTORE_HTTP_ENABLED", "true")
        .env("FERRICSTORE_HTTP_PORT", member.http.to_string())
        .env("FERRICSTORE_STOP_WITH_STDIN", "true")
        .stdin(Stdio::piped())
        .stdout(log)
        .stderr(errors)
        .spawn()
}
