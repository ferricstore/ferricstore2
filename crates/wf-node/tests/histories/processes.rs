//! Members as child processes of the test (ADR-045), each on loopback ports
//! of its own. A member stops once its standard input closes, so none
//! outlives the test process. Members that share the host's loopback cannot
//! be cut off from each other: a group of processes has no partitions.

use std::fs::{self, OpenOptions};
use std::io;
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::Duration;

use crate::TestResult;
use crate::cuts::Dropped;
use crate::group::{Member, Runtime, port};

/// The members' native and peer ports.
pub(crate) struct Processes {
    /// Native and peer ports, by member index.
    ports: Vec<(u16, u16)>,
    /// `--cluster-nodes`, the same for every member.
    nodes: String,
}

impl Processes {
    /// Ports for `members`.
    pub(crate) fn new(members: &[Member]) -> io::Result<Self> {
        let mut ports = Vec::new();
        for _member in members {
            ports.push((port()?, port()?));
        }
        let nodes: Vec<String> = ports
            .iter()
            .map(|(native, peer)| format!("127.0.0.1:{native}:{peer}"))
            .collect();
        Ok(Self {
            ports,
            nodes: nodes.join(","),
        })
    }

    fn ports(&self, member: &Member) -> TestResult<(u16, u16)> {
        member
            .id
            .checked_sub(1)
            .and_then(|index| self.ports.get(index))
            .copied()
            .ok_or_else(|| format!("no ports for m{}", member.id).into())
    }
}

impl Runtime for Processes {
    /// Starts `member`, its output appended to its log. It snapshots every
    /// 300 entries and keeps 100 behind a snapshot, so a member behind or
    /// wiped installs snapshots.
    fn spawn(&self, member: &Member) -> TestResult<Child> {
        let (native, peer) = self.ports(member)?;
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&member.log)?;
        let errors = log.try_clone()?;
        Ok(Command::new(env!("CARGO_BIN_EXE_ferricstore2"))
            .arg("--data-dir")
            .arg(&member.dir)
            .args(["--port", &native.to_string()])
            .args(["--peer-port", &peer.to_string()])
            .args(["--shards", "2", "--discovery", "static"])
            .args(["--cluster-nodes", &self.nodes])
            .args(["--node-id", &member.id.to_string()])
            .args(["--snapshot-every", "300", "--keep-logs", "100"])
            .env("FERRICSTORE_HTTP_ENABLED", "true")
            .env("FERRICSTORE_HTTP_PORT", member.http.to_string())
            .env("FERRICSTORE_STOP_WITH_STDIN", "true")
            .stdin(Stdio::piped())
            .stdout(log)
            .stderr(errors)
            .spawn()?)
    }

    fn kill(&self, _member: &Member, child: &mut Child) -> TestResult<Option<ExitStatus>> {
        // An exited child has nothing left to kill; the wait reaps it. The
        // kill ends a node with `SIGKILL`, so any other end was its own.
        let _killed = child.kill();
        let status = child.wait()?;
        Ok((status.signal() != Some(SIGKILL)).then_some(status))
    }

    fn power_off(&self, member: &Member, _child: &mut Child) -> TestResult<Option<ExitStatus>> {
        Err(format!(
            "m{} is a process on the host: its power is the host's",
            member.id
        )
        .into())
    }

    fn wipe(&self, member: &Member) -> TestResult {
        Ok(empty(&member.dir)?)
    }

    fn keep(&self, _member: &Member) -> TestResult {
        // Its data directory is there.
        Ok(())
    }

    fn pause(&self, _member: &Member, child: &Child) -> TestResult {
        signal(child, "STOP")
    }

    fn resume(&self, _member: &Member, child: &Child) -> TestResult {
        signal(child, "CONT")
    }

    fn isolate(&self, member: &Member) -> TestResult {
        Err(format!(
            "m{} is a process on the host's loopback: it cannot be cut off",
            member.id
        )
        .into())
    }

    fn rejoin(&self, _member: &Member) -> TestResult {
        Ok(())
    }

    fn drop_traffic(&self, member: &Member, _dropped: &Dropped) -> TestResult {
        self.isolate(member)
    }

    fn pass_traffic(&self, _member: &Member) -> TestResult {
        Ok(())
    }

    fn shift(&self, member: &Member, _offset: i64) -> TestResult {
        Err(format!(
            "m{} is a process on the host: its clock is the host's",
            member.id
        )
        .into())
    }

    fn contained(&self) -> bool {
        false
    }

    fn shell(&self, member: &Member, _script: &str) -> TestResult<String> {
        Err(format!("m{} is a process on the host: it has no shell", member.id).into())
    }

    fn reaches(&self, _from: &Member, to: &Member) -> TestResult<bool> {
        let (_, peer) = self.ports(to)?;
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, peer));
        Ok(TcpStream::connect_timeout(&address, Duration::from_secs(1)).is_ok())
    }

    fn hears(&self, member: &Member, peer: &Member) -> TestResult<bool> {
        self.reaches(peer, member)
    }
}

/// The signal a kill sends.
const SIGKILL: i32 = 9;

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

/// Removes everything in `dir` and keeps `dir`.
fn empty(dir: &Path) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            fs::remove_dir_all(entry.path())?;
        } else {
            fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}
