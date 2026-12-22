//! Members in containers (ADR-045, step 2), so that a fault can cut one off
//! from its peers while its clients still reach it.
//!
//! Each container is on two networks. On its peers' network, which is
//! internal, it has the address the members' list names; on its clients'
//! network, its HTTP port is published on a loopback port of the host. A
//! member cut off leaves its peers' network: its only route to its peers is
//! then its clients' network's gateway, and Docker drops traffic between
//! networks, so neither side reaches the other. Their connections hang, as
//! they do when a network drops packets, instead of being refused. Joining
//! it again gives it its address back. For a partial cut a member stays on
//! that network and its container drops some of the traffic (`cuts`).
//!
//! A container runs the host's node binary, read-only, in an Ubuntu 24.04
//! image (`image`), as the host's user, with its data directory on a disk of
//! its own (`disks`) and a gigabyte of memory, swap included. The test
//! attaches to it with `docker start --attach --interactive`: that client
//! ends when the container does, with its exit status, and the node stops
//! once the client's standard input closes, as it does when the test
//! process ends. Dropping the group removes its containers and networks;
//! the next group removes those of a test process that no longer runs, and
//! a node stops by itself at the latest `lifetime` after it started.

use std::fs::{self, OpenOptions};
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use crate::TestResult;
use crate::clocks;
use crate::cuts::{self, Dropped};
use crate::disks;
use crate::group::{Member, Runtime};
use crate::image;

/// The label on every container and network these tests make; its value
/// is the id of the test process that made it.
const LABEL: &str = "wf-histories";

/// Each container's memory, swap included.
const MEMORY: &str = "1g";

/// The node's native port inside its container.
const NATIVE: u16 = 6388;

/// The node's peer port inside its container.
const PEER: u16 = 7388;

/// The node's HTTP port inside its container.
const HTTP: u16 = 8080;

/// A port nothing listens on: the discard service's.
const CLOSED: u16 = 9;

/// How long a container has to start, and a killed one to stop.
const STOP: Duration = Duration::from_secs(30);

/// How long, in seconds, a probe of a peer's port waits to connect.
const REACH: &str = "2";

/// The groups this process has made, for their names.
static MADE: AtomicUsize = AtomicUsize::new(0);

/// The node binary the containers run: `WF_HISTORY_NODE_BIN`, else, on
/// Linux, the one cargo built for these tests.
pub(crate) fn node_binary() -> TestResult<PathBuf> {
    if let Some(path) = std::env::var_os("WF_HISTORY_NODE_BIN") {
        return Ok(fs::canonicalize(path)?);
    }
    if std::env::consts::OS == "linux" {
        return Ok(PathBuf::from(env!("CARGO_BIN_EXE_ferricstore2")));
    }
    Err(
        "containers run a Linux build of the node: set WF_HISTORY_NODE_BIN to one, as \
         scripts/histories-containers.sh does"
            .into(),
    )
}

/// The last release's Linux build of the node: `WF_HISTORY_OLD_NODE_BIN`.
pub(crate) fn last_release() -> TestResult<PathBuf> {
    let path = std::env::var_os("WF_HISTORY_OLD_NODE_BIN").ok_or(
        "an upgrade starts from the last release: set WF_HISTORY_OLD_NODE_BIN to its Linux \
         node, as scripts/histories-containers.sh does",
    )?;
    Ok(fs::canonicalize(path)?)
}

/// A group's containers and its two networks.
pub(crate) struct Containers {
    /// Container names, by member index.
    names: Vec<String>,
    /// Addresses on the peers' network, by member index.
    addresses: Vec<String>,
    /// The peers' network.
    peers: String,
    /// The clients' network.
    clients: String,
}

impl Containers {
    /// Makes a container for each of `members`, not yet started, running
    /// its node for at most `lifetime`.
    pub(crate) fn new(members: &[Member], lifetime: Duration) -> TestResult<Self> {
        docker(&["version", "--format", "{{.Server.Version}}"])
            .map_err(|error| format!("these runs need Docker: {error}"))?;
        image::ready()?;
        sweep()?;
        let pid = std::process::id();
        let tag = format!("wfh-{pid}-{}", MADE.fetch_add(1, Ordering::Relaxed));
        let label = format!("{LABEL}={pid}");
        let mut containers = Self {
            names: Vec::new(),
            addresses: Vec::new(),
            peers: format!("{tag}-peers"),
            clients: format!("{tag}-clients"),
        };
        let prefix = peers_network(&containers.peers, &label, pid)?;
        docker(&["network", "create", "--label", &label, &containers.clients])?;
        containers.addresses = members
            .iter()
            .map(|member| format!("{prefix}.{}", member.id.saturating_add(10)))
            .collect();
        let nodes: Vec<String> = containers
            .addresses
            .iter()
            .map(|address| format!("{address}:{NATIVE}:{PEER}"))
            .collect();
        let nodes = nodes.join(",");
        let user = format!("{}:{}", id("-u")?, id("-g")?);
        for (member, address) in members.iter().zip(containers.addresses.clone()) {
            clocks::prepare(member)?;
            disks::replace(member)?;
            let name = format!("{tag}-m{}", member.id);
            containers.names.push(name.clone());
            create(&Spec {
                name: &name,
                member,
                user: &user,
                label: &label,
                clients: &containers.clients,
                nodes: &nodes,
                lifetime,
            })?;
            docker(&[
                "network",
                "connect",
                "--ip",
                &address,
                &containers.peers,
                &name,
            ])?;
        }
        Ok(containers)
    }

    fn name(&self, member: &Member) -> TestResult<&str> {
        by_member(&self.names, member)
    }

    fn address(&self, member: &Member) -> TestResult<&str> {
        by_member(&self.addresses, member)
    }

    /// Gives `member`'s packet filter `rules`, as its container's root with
    /// every capability, which only this command has.
    fn filter(&self, member: &Member, rules: &str) -> TestResult {
        let name = self.name(member)?;
        let root = ["exec", "--privileged", "--user", "0", name];
        docker(&[&root[..], &["nft", rules]].concat()).map(drop)
    }

    /// How many datagrams came to `member` for a port nothing listens on.
    fn strays(&self, member: &Member) -> TestResult<u64> {
        let counts = docker(&["exec", self.name(member)?, "cat", "/proc/net/snmp"])?;
        // Two lines name the counts and give them, `NoPorts` second.
        counts
            .lines()
            .filter_map(|line| line.strip_prefix("Udp: "))
            .nth(1)
            .and_then(|counts| counts.split(' ').nth(1))
            .and_then(|count| count.parse().ok())
            .ok_or_else(|| format!("m{} counts no datagrams: {counts}", member.id).into())
    }
}

/// `member`'s entry in `entries`, which are by member index.
fn by_member<'e>(entries: &'e [String], member: &Member) -> TestResult<&'e str> {
    member
        .id
        .checked_sub(1)
        .and_then(|index| entries.get(index))
        .map(String::as_str)
        .ok_or_else(|| format!("no container for m{}", member.id).into())
}

impl Runtime for Containers {
    /// Starts `member`'s container and returns once it runs, or once the
    /// client ended: the client starts the container only after it has
    /// attached, and a kill or a pause sent before then finds nothing that
    /// runs, and is lost.
    fn spawn(&self, member: &Member) -> TestResult<Child> {
        let name = self.name(member)?;
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&member.log)?;
        let errors = log.try_clone()?;
        let mut child = Command::new("docker")
            .args(["start", "--attach", "--interactive", name])
            .stdin(Stdio::piped())
            .stdout(log)
            .stderr(errors)
            .spawn()?;
        let deadline = Instant::now().checked_add(STOP).ok_or("no deadline")?;
        while Instant::now() < deadline {
            let running = docker(&["inspect", "--format", "{{.State.Running}}", name])?;
            if running == "true" || child.try_wait()?.is_some() {
                return Ok(child);
            }
            thread::sleep(Duration::from_millis(20));
        }
        Err(format!("m{} did not start within {STOP:?}", member.id).into())
    }

    fn kill(&self, member: &Member, child: &mut Child) -> TestResult<Option<ExitStatus>> {
        // A container that stopped by itself has nothing left to kill: its
        // status is its node's own.
        let killed = docker(&["kill", self.name(member)?]).is_ok();
        let status = ended(member, child)?;
        Ok((!killed).then_some(status))
    }

    fn power_off(&self, member: &Member, child: &mut Child) -> TestResult<Option<ExitStatus>> {
        let root = ["exec", "--privileged", "--user", "0", self.name(member)?];
        let cut = Command::new("docker")
            .args(root)
            .args(["perl", "-e", disks::CUT])
            .stdin(Stdio::null())
            .output()?;
        // The container may stop before the command in it ends, so what it
        // printed counts, not its status. A container that stopped by
        // itself ran no command: its status is its node's own.
        let off = String::from_utf8_lossy(&cut.stdout).trim() == disks::OFF;
        let status = ended(member, child).map_err(|error| {
            let why = String::from_utf8_lossy(&cut.stderr);
            format!("{error} (power cut: {})", why.trim())
        })?;
        Ok((!off).then_some(status))
    }

    fn wipe(&self, member: &Member) -> TestResult {
        disks::replace(member)
    }

    fn keep(&self, member: &Member) -> TestResult {
        disks::keep(member, self.name(member)?)
    }

    fn pause(&self, member: &Member, _child: &Child) -> TestResult {
        docker(&["pause", self.name(member)?]).map(drop)
    }

    fn resume(&self, member: &Member, _child: &Child) -> TestResult {
        docker(&["unpause", self.name(member)?]).map(drop)
    }

    fn isolate(&self, member: &Member) -> TestResult {
        docker(&["network", "disconnect", &self.peers, self.name(member)?]).map(drop)
    }

    fn rejoin(&self, member: &Member) -> TestResult {
        let address = self.address(member)?;
        docker(&[
            "network",
            "connect",
            "--ip",
            address,
            &self.peers,
            self.name(member)?,
        ])
        .map(drop)
    }

    fn drop_traffic(&self, member: &Member, dropped: &Dropped) -> TestResult {
        let addresses = |peers: &[usize]| -> Vec<&str> {
            peers
                .iter()
                .filter_map(|&peer| self.addresses.get(peer).map(String::as_str))
                .collect()
        };
        let rules = cuts::rules(&addresses(&dropped.from), &addresses(&dropped.to));
        self.filter(member, &rules)
    }

    fn pass_traffic(&self, member: &Member) -> TestResult {
        self.filter(member, cuts::NONE)
    }

    fn shift(&self, member: &Member, offset: i64) -> TestResult {
        clocks::set(member, offset)
    }

    fn contained(&self) -> bool {
        true
    }

    fn shell(&self, member: &Member, script: &str) -> TestResult<String> {
        docker(&["exec", self.name(member)?, "bash", "-c", script])
    }

    fn reaches(&self, from: &Member, to: &Member) -> TestResult<bool> {
        let connect = format!("exec 3<>/dev/tcp/{}/{PEER}", self.address(to)?);
        let status = Command::new("docker")
            .args(["exec", self.name(from)?, "timeout", REACH, "bash", "-c"])
            .arg(connect)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()?;
        // 1: bash could not connect; 124: the probe timed out. Any other
        // failure is `docker exec`'s, and says nothing of the network.
        match status.code() {
            Some(0) => Ok(true),
            Some(1 | 124) => Ok(false),
            _ => Err(format!("probe from m{} to m{}: {status}", from.id, to.id).into()),
        }
    }

    /// Sends `member` datagrams from `peer`, to a port nothing listens on:
    /// its kernel counts those that come in.
    fn hears(&self, member: &Member, peer: &Member) -> TestResult<bool> {
        let before = self.strays(member)?;
        let send = format!(
            "for _ in 1 2 3; do echo > /dev/udp/{}/{CLOSED}; done",
            self.address(member)?
        );
        // A port nothing listens on answers so, which fails the next send.
        let _sent = docker(&["exec", self.name(peer)?, "bash", "-c", &send]);
        thread::sleep(Duration::from_millis(200));
        Ok(self.strays(member)? > before)
    }
}

/// Waits until `child` ended, as its container stops: its status.
fn ended(member: &Member, child: &mut Child) -> TestResult<ExitStatus> {
    let deadline = Instant::now().checked_add(STOP).ok_or("no deadline")?;
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait()? {
            return Ok(status);
        }
        thread::sleep(Duration::from_millis(20));
    }
    Err(format!("m{} did not stop within {STOP:?} of its kill", member.id).into())
}

impl Drop for Containers {
    fn drop(&mut self) {
        if !self.names.is_empty() {
            let mut remove = vec!["rm", "--force", "--volumes"];
            remove.extend(self.names.iter().map(String::as_str));
            let _removed = docker(&remove);
        }
        let _removed = docker(&["network", "rm", &self.peers, &self.clients]);
    }
}

/// What a member's container is made of.
struct Spec<'s> {
    name: &'s str,
    member: &'s Member,
    /// `uid:gid`, the host user's, whom the node runs as.
    user: &'s str,
    label: &'s str,
    clients: &'s str,
    /// `--cluster-nodes`, the same for every member.
    nodes: &'s str,
    lifetime: Duration,
}

/// Makes `spec`'s container, not yet started.
fn create(spec: &Spec<'_>) -> TestResult {
    let member = spec.member;
    let mut args: Vec<String> = [
        "create",
        "--name",
        spec.name,
        "--label",
        spec.label,
        "--network",
        spec.clients,
        "--interactive",
        "--memory",
        MEMORY,
        "--memory-swap",
        MEMORY,
    ]
    .map(String::from)
    .to_vec();
    args.extend(disks::options(member));
    let settings = [
        "FERRICSTORE_HTTP_ENABLED=true".to_owned(),
        "FERRICSTORE_HTTP_BIND=0.0.0.0".to_owned(),
        format!("FERRICSTORE_HTTP_PORT={HTTP}"),
        "FERRICSTORE_STOP_WITH_STDIN=true".to_owned(),
    ];
    for setting in settings {
        args.extend(["--env".to_owned(), setting]);
    }
    args.extend([
        "--publish".to_owned(),
        format!("127.0.0.1:{}:{HTTP}", member.http),
        "--mount".to_owned(),
        format!(
            "type=bind,source={},target=/usr/local/bin/ferricstore2,readonly",
            member.node.display()
        ),
        "--mount".to_owned(),
        clocks::mount(member),
        image::name(),
    ]);
    let lifetime = format!("{}s", spec.lifetime.as_secs());
    let (native, peer, id) = (NATIVE.to_string(), PEER.to_string(), member.id.to_string());
    args.extend(disks::boot(spec.user));
    args.extend(["timeout", "--kill-after", "10s", &lifetime].map(String::from));
    args.extend(clocks::preload());
    args.extend(
        [
            "/usr/local/bin/ferricstore2",
            "--data-dir",
            "/data",
            "--host",
            "0.0.0.0",
            "--port",
            &native,
            "--peer-port",
            &peer,
            "--shards",
            "2",
            "--discovery",
            "static",
            "--cluster-nodes",
            spec.nodes,
            "--node-id",
            &id,
            "--snapshot-every",
            "300",
            "--keep-logs",
            "100",
        ]
        .map(String::from),
    );
    docker(&args).map(drop)
}

/// Makes the peers' network, internal, on a /24 of 10.200.0.0 to
/// 10.249.255.0 that no other network holds: the subnet's first three
/// octets.
fn peers_network(name: &str, label: &str, pid: u32) -> TestResult<String> {
    let start = usize::try_from(pid).unwrap_or_default().wrapping_mul(7_919);
    let mut why = String::new();
    for attempt in 0..64_usize {
        let pick = start.wrapping_add(attempt.wrapping_mul(97)) % (50 * 256);
        let prefix = format!("10.{}.{}", 200 + pick / 256, pick % 256);
        let subnet = format!("{prefix}.0/24");
        let made = docker(&[
            "network",
            "create",
            "--internal",
            "--subnet",
            &subnet,
            "--label",
            label,
            name,
        ]);
        match made {
            Ok(_) => return Ok(prefix),
            Err(error) => why = error.to_string(),
        }
    }
    Err(format!("no subnet for {name}: {why}").into())
}

/// Removes the containers and networks of test processes that no longer
/// run.
fn sweep() -> TestResult {
    let filter = format!("label={LABEL}");
    let format = format!("{{{{.ID}}}} {{{{.Label \"{LABEL}\"}}}}");
    let listed = docker(&["ps", "--all", "--filter", &filter, "--format", &format])?;
    let containers = orphans(&listed, runs);
    if !containers.is_empty() {
        let mut remove = vec!["rm", "--force", "--volumes"];
        remove.extend(containers.iter().map(String::as_str));
        docker(&remove)?;
    }
    let listed = docker(&["network", "ls", "--filter", &filter, "--format", &format])?;
    let networks = orphans(&listed, runs);
    if !networks.is_empty() {
        let mut remove = vec!["network", "rm"];
        remove.extend(networks.iter().map(String::as_str));
        docker(&remove)?;
    }
    Ok(())
}

/// The ids in `listing`, one `id pid` a line, whose process no longer runs
/// by `runs`. A line without a pid that parses is kept.
pub(crate) fn orphans(listing: &str, runs: impl Fn(u32) -> bool) -> Vec<String> {
    listing
        .lines()
        .filter_map(|line| {
            let (id, pid) = line.trim().split_once(' ')?;
            let pid: u32 = pid.trim().parse().ok()?;
            (!runs(pid)).then(|| id.to_owned())
        })
        .collect()
}

/// Whether process `pid` may still run: only `kill`'s "No such process"
/// says it does not.
fn runs(pid: u32) -> bool {
    Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stdin(Stdio::null())
        .output()
        .map_or(true, |output| {
            output.status.success()
                || !String::from_utf8_lossy(&output.stderr).contains("No such process")
        })
}

/// The host user's id (`-u`) or group id (`-g`).
fn id(which: &str) -> TestResult<String> {
    let output = Command::new("id").arg(which).output()?;
    if !output.status.success() {
        return Err(format!("id {which}: {}", output.status).into());
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

/// Runs `docker` with `args`: what it printed, or why it failed.
pub(crate) fn docker<T: AsRef<str>>(args: &[T]) -> TestResult<String> {
    let output = Command::new("docker")
        .args(args.iter().map(AsRef::as_ref))
        .stdin(Stdio::null())
        .output()?;
    if output.status.success() {
        return Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned());
    }
    let words: Vec<&str> = args.iter().map(AsRef::as_ref).collect();
    Err(format!(
        "docker {}: {}: {}",
        words.join(" "),
        output.status,
        String::from_utf8_lossy(&output.stderr).trim()
    )
    .into())
}
