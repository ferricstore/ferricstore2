//! A group's three members (ADR-045), each with its data directory, its log
//! and the loopback port its clients reach its HTTP API on, run by a
//! runtime: as child processes of the test, or in containers whose network
//! to their peers a fault can cut, in full or in part. Members are killed,
//! paused, resumed, wiped, cut off and joined again as the faults ask, and started again, as
//! a service manager starts one, when one stopped by itself. In containers,
//! a member's wall clock can be shifted too.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Child, ExitStatus};
use std::time::{Duration, Instant};

use crate::TestResult;
use crate::client;
use crate::containers::Containers;
use crate::cuts::Dropped;
use crate::processes::Processes;

/// The members of a group.
pub(crate) const MEMBERS: usize = 3;

/// The exit status of a node a lost round stopped (`main.rs`'s
/// `POISONED`), for its supervisor to start it again.
pub(crate) const POISONED: i32 = 75;

/// How long a node may take to stop by itself once told to, or once it
/// stopped, for the child that runs it to end.
const STOPS: Duration = Duration::from_secs(30);

/// One member, as every runtime sees it.
pub(crate) struct Member {
    /// Its node id, from 1.
    pub(crate) id: usize,
    pub(crate) dir: PathBuf,
    pub(crate) log: PathBuf,
    /// The loopback port its clients reach its HTTP API on.
    pub(crate) http: u16,
    /// The child that ends when its node stops, with the node's status.
    child: Option<Child>,
    /// How its node stopped by itself, when a kill found it stopped, for
    /// `restart_stopped` to note.
    stopped: Option<ExitStatus>,
    paused: bool,
    isolated: bool,
    /// Whether it drops traffic for a partial cut.
    dropping: bool,
}

/// How a group's members run.
pub(crate) trait Runtime {
    /// Starts `member`'s node, its output appended to its log: a child that
    /// ends when the node stops, with the node's exit status. The node
    /// stops once the child's standard input closes.
    fn spawn(&self, member: &Member) -> TestResult<Child>;

    /// Stops `member`'s node at once, as `SIGKILL` does, and reaps `child`:
    /// the node's status when it had stopped by itself, which the kill then
    /// found stopped.
    fn kill(&self, member: &Member, child: &mut Child) -> TestResult<Option<ExitStatus>>;

    /// Pauses `member`'s node, as `SIGSTOP` does.
    fn pause(&self, member: &Member, child: &Child) -> TestResult;

    /// Resumes `member`'s paused node.
    fn resume(&self, member: &Member, child: &Child) -> TestResult;

    /// Cuts `member` off from its peers; its clients still reach it.
    fn isolate(&self, member: &Member) -> TestResult;

    /// Joins a cut-off `member` to its peers again.
    fn rejoin(&self, member: &Member) -> TestResult;

    /// Has `member` drop what `dropped` names, without a word to either end.
    fn drop_traffic(&self, member: &Member, dropped: &Dropped) -> TestResult;

    /// Has `member` drop nothing again.
    fn pass_traffic(&self, member: &Member) -> TestResult;

    /// Whether `isolate` and `drop_traffic` can cut a member off.
    fn partitions(&self) -> bool;

    /// Sets `member`'s wall clock, as its node reads it, `offset` seconds
    /// from the host's; its monotonic clock stays the host's.
    fn shift(&self, member: &Member, offset: i64) -> TestResult;

    /// Whether `shift` can set a member's clock.
    fn clocks(&self) -> bool;

    /// Whether `from` opens a connection to `to`'s peer port.
    fn reaches(&self, from: &Member, to: &Member) -> TestResult<bool>;

    /// Whether `member` gets what `peer` sends it, which one way is enough
    /// for.
    fn hears(&self, member: &Member, peer: &Member) -> TestResult<bool>;
}

/// Where a group's members run.
#[derive(Clone)]
pub(crate) enum Kind {
    /// As child processes of the test.
    Processes,
    /// In containers, each running this Linux build of the node.
    Containers(PathBuf),
}

impl Kind {
    /// What a run's summary calls it.
    pub(crate) fn name(&self) -> &'static str {
        match self {
            Self::Processes => "processes",
            Self::Containers(_) => "containers",
        }
    }
}

/// A group's members.
pub(crate) struct Group {
    runtime: Box<dyn Runtime>,
    members: Vec<Member>,
}

impl Group {
    /// Starts three members of `kind`, each with a directory under `root`.
    /// A container's node stops by itself `lifetime` after it started.
    pub(crate) fn start(root: &Path, kind: &Kind, lifetime: Duration) -> TestResult<Self> {
        let mut members = Vec::new();
        for id in 1..=MEMBERS {
            let dir = root.join(format!("m{id}"));
            fs::create_dir_all(&dir)?;
            members.push(Member {
                id,
                dir,
                log: root.join(format!("m{id}.log")),
                http: port()?,
                child: None,
                stopped: None,
                paused: false,
                isolated: false,
                dropping: false,
            });
        }
        let runtime: Box<dyn Runtime> = match kind {
            Kind::Processes => Box::new(Processes::new(&members)?),
            Kind::Containers(binary) => Box::new(Containers::new(&members, binary, lifetime)?),
        };
        let mut group = Self { runtime, members };
        for index in 0..MEMBERS {
            group.restart(index)?;
        }
        Ok(group)
    }

    /// Each member's HTTP port, by index.
    pub(crate) fn http_ports(&self) -> Vec<u16> {
        self.members.iter().map(|member| member.http).collect()
    }

    /// Whether a member can be cut off from its peers.
    pub(crate) fn partitions(&self) -> bool {
        self.runtime.partitions()
    }

    /// Whether a member's clock can be shifted.
    pub(crate) fn clocks(&self) -> bool {
        self.runtime.clocks()
    }

    fn parts(&mut self, index: usize) -> TestResult<(&dyn Runtime, &mut Member)> {
        let member = self
            .members
            .get_mut(index)
            .ok_or_else(|| format!("no member {index}"))?;
        Ok((self.runtime.as_ref(), member))
    }

    /// Stops the member at once, as `SIGKILL` does.
    pub(crate) fn kill(&mut self, index: usize) -> TestResult {
        let (runtime, member) = self.parts(index)?;
        if let Some(mut child) = member.child.take() {
            // A node that stopped by itself just before is noted as such.
            if let Some(status) = runtime.kill(member, &mut child)? {
                member.stopped = Some(status);
            }
        }
        member.paused = false;
        member.dropping = false;
        Ok(())
    }

    /// Pauses the member, as `SIGSTOP` does.
    pub(crate) fn pause(&mut self, index: usize) -> TestResult {
        let (runtime, member) = self.parts(index)?;
        let Some(child) = &member.child else {
            return Ok(());
        };
        match runtime.pause(member, child) {
            Ok(()) => member.paused = true,
            // A node that stopped by itself just before has nothing to
            // pause: `restart_stopped` notes it next.
            Err(error) => {
                if !ended(member.child.as_mut())? {
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    /// Resumes a paused member.
    pub(crate) fn resume(&mut self, index: usize) -> TestResult {
        let (runtime, member) = self.parts(index)?;
        if let (Some(child), true) = (&member.child, member.paused) {
            runtime.resume(member, child)?;
        }
        member.paused = false;
        Ok(())
    }

    /// Kills the member and empties its data directory.
    pub(crate) fn wipe(&mut self, index: usize) -> TestResult {
        self.kill(index)?;
        let (_, member) = self.parts(index)?;
        empty(&member.dir)?;
        Ok(())
    }

    /// Starts the member unless it runs.
    pub(crate) fn restart(&mut self, index: usize) -> TestResult {
        let (runtime, member) = self.parts(index)?;
        if member.child.is_none() {
            member.child = Some(runtime.spawn(member)?);
        }
        Ok(())
    }

    /// Cuts the member off from its peers; its clients still reach it.
    pub(crate) fn isolate(&mut self, index: usize) -> TestResult {
        let (runtime, member) = self.parts(index)?;
        if !member.isolated {
            runtime.isolate(member)?;
            member.isolated = true;
        }
        Ok(())
    }

    /// Joins a cut-off member to its peers again.
    pub(crate) fn rejoin(&mut self, index: usize) -> TestResult {
        let (runtime, member) = self.parts(index)?;
        if member.isolated {
            runtime.rejoin(member)?;
            member.isolated = false;
        }
        Ok(())
    }

    /// Has the member `dropped` names drop what it names, for a partial cut.
    pub(crate) fn drop_traffic(&mut self, dropped: &Dropped) -> TestResult {
        let (runtime, member) = self.parts(dropped.at)?;
        match runtime.drop_traffic(member, dropped) {
            Ok(()) => member.dropping = true,
            // As for a pause: a node that stopped by itself just before.
            Err(error) => {
                if !ended(member.child.as_mut())? {
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    /// Has the member drop nothing again.
    pub(crate) fn pass_traffic(&mut self, index: usize) -> TestResult {
        let (runtime, member) = self.parts(index)?;
        if member.dropping {
            // A node that stopped by itself took its rules with it.
            if let Err(error) = runtime.pass_traffic(member)
                && !ended(member.child.as_mut())?
            {
                return Err(error);
            }
            member.dropping = false;
        }
        Ok(())
    }

    /// Sets the member's wall clock `offset` seconds from the host's.
    pub(crate) fn shift(&mut self, index: usize, offset: i64) -> TestResult {
        let (runtime, member) = self.parts(index)?;
        runtime.shift(member, offset)
    }

    /// The member's status once it stopped by itself, which it then keeps
    /// until it is started again.
    pub(crate) fn exited(&mut self, index: usize) -> TestResult<Option<ExitStatus>> {
        let (_, member) = self.parts(index)?;
        let exited = match &mut member.child {
            Some(child) => child.try_wait()?,
            None => None,
        };
        if exited.is_some() {
            member.child = None;
            member.paused = false;
            member.dropping = false;
        }
        Ok(exited)
    }

    /// Closes the member's standard input and waits until its node stopped,
    /// as a node then does, without noting the stop: the member is then as a
    /// fault finds one that stopped by itself just before.
    pub(crate) fn stop_unnoted(&mut self, index: usize) -> TestResult {
        let (_, member) = self.parts(index)?;
        let id = member.id;
        let child = member.child.as_mut().ok_or("the member does not run")?;
        drop(child.stdin.take());
        if ended(Some(child))? {
            Ok(())
        } else {
            Err(format!("m{id} did not stop within {STOPS:?}").into())
        }
    }

    /// Starts again each member that stopped by itself, and notes those a
    /// kill found stopped: their ids and statuses.
    pub(crate) fn restart_stopped(&mut self) -> TestResult<Vec<(usize, ExitStatus)>> {
        let mut stopped = Vec::new();
        for index in 0..MEMBERS {
            let (_, member) = self.parts(index)?;
            if let Some(status) = member.stopped.take() {
                stopped.push((member.id, status));
            }
            if let Some(status) = self.exited(index)? {
                let (_, member) = self.parts(index)?;
                stopped.push((member.id, status));
                self.restart(index)?;
            }
        }
        Ok(stopped)
    }

    /// The member's data directory and the log its node's output goes to.
    pub(crate) fn files(&self, index: usize) -> TestResult<(&Path, &Path)> {
        let member = self
            .members
            .get(index)
            .ok_or_else(|| format!("no member {index}"))?;
        Ok((&member.dir, &member.log))
    }

    /// Joins every cut-off member, resumes every paused one, sets every
    /// clock on the host's again and starts every one that does not run:
    /// those that stopped by themselves, with their status.
    pub(crate) fn heal(&mut self) -> TestResult<Vec<(usize, ExitStatus)>> {
        for index in 0..MEMBERS {
            self.rejoin(index)?;
            self.pass_traffic(index)?;
            self.resume(index)?;
            if self.clocks() {
                self.shift(index, 0)?;
            }
        }
        let stopped = self.restart_stopped()?;
        for index in 0..MEMBERS {
            self.restart(index)?;
        }
        Ok(stopped)
    }

    /// Whether the member says it leads.
    pub(crate) fn leads(&self, index: usize) -> bool {
        self.members.get(index).is_some_and(|member| {
            !member.paused && client::probe(member.http, "/leader") == Some(200)
        })
    }

    /// The first member that says it leads, if one does.
    pub(crate) fn leader(&self) -> Option<usize> {
        (0..MEMBERS).find(|&index| self.leads(index))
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

    /// Whether member `from` opens a connection to member `to`'s peer port.
    pub(crate) fn reaches(&self, from: usize, to: usize) -> TestResult<bool> {
        match (self.members.get(from), self.members.get(to)) {
            (Some(source), Some(target)) => self.runtime.reaches(source, target),
            _ => Err(format!("no members {from} and {to}").into()),
        }
    }

    /// Whether member `index` gets what member `peer` sends it.
    pub(crate) fn hears(&self, index: usize, peer: usize) -> TestResult<bool> {
        match (self.members.get(index), self.members.get(peer)) {
            (Some(member), Some(peer)) => self.runtime.hears(member, peer),
            _ => Err(format!("no members {index} and {peer}").into()),
        }
    }
}

impl Drop for Group {
    fn drop(&mut self) {
        for index in 0..MEMBERS {
            let _resumed = self.resume(index);
            let _killed = self.kill(index);
        }
    }
}

/// A loopback port no other test holds.
pub(crate) fn port() -> io::Result<u16> {
    wf_test_support::ports::loopback().map(|address| address.port())
}

/// Whether `child` ends within [`STOPS`], or there is none.
fn ended(child: Option<&mut Child>) -> TestResult<bool> {
    let Some(child) = child else {
        return Ok(true);
    };
    let deadline = Instant::now().checked_add(STOPS).ok_or("no deadline")?;
    while Instant::now() < deadline {
        if child.try_wait()?.is_some() {
            return Ok(true);
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(false)
}

/// Removes everything in `dir` and keeps `dir`, which a container mounts.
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
