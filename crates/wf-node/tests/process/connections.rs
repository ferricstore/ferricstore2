//! What a connection that asks for nothing costs the node (ADR-039): a
//! worker between two jobs holds one, so a node with many workers holds
//! many. The test opens them against the binary and reads the memory the
//! operating system counts for the node, so nothing a connection holds is
//! left out: its task, its buffers, its queue and what the runtime keeps
//! for its socket.
//!
//! It opens them in two rounds and counts the second. The first round also
//! pays for what the node sets up once, whoever connects: its threads'
//! stacks, and the memory its allocator keeps for requests under way.
//!
//! The test runs as two processes. A process may hold only so many open
//! files (256 by default on macOS), fewer than the test opens, and safe
//! Rust cannot raise the limit; a shell can. So the node starts under a
//! shell that raises it, and so does a second copy of this test, which
//! finds [`HELD_PORT`] set and only opens the connections and holds them.

use std::ffi::OsStr;
use std::io::{BufRead, BufReader, Lines, Write};
use std::process::{Child, ChildStdout, Command, Stdio};
use std::time::{Duration, Instant};

use super::{TestResult, data_dir, served, serving, with_descriptors, with_port};

/// Connections opened in each round: enough that what they hold together
/// is far over what the node's memory moves by on its own.
const CONNECTIONS: u64 = 1_500;
/// Open files the node and the client half may each hold.
const DESCRIPTORS: &str = "8192";
/// The most one more idle connection may cost, in bytes. It costs about
/// 2,800 on macOS and 1,500 to 2,900 on Linux, by how the memory the
/// allocator takes from the system falls; before ADR-039 it cost about
/// 10,000.
const MOST_BYTES_EACH: u64 = 4_500;
/// What an idle node's memory moves by on its own, in KiB: 90 bytes for each
/// connection of a round.
const SETTLED_KIB: u64 = 128;
/// Set for the client half: the port to open the connections on.
const HELD_PORT: &str = "WF_TEST_HELD_PORT";
/// This test's name, which the client half is started by.
const NAME: &str = "connections::an_idle_connection_costs_the_node_little_memory";

/// The node, and the port it serves.
fn node(dir: &std::path::Path) -> TestResult<(Child, u16)> {
    let binary = OsStr::new(env!("CARGO_BIN_EXE_ferricstore2"));
    let mut node = with_descriptors(binary, DESCRIPTORS);
    node.args(["--port", "0", "--shards", "2"]);
    with_port(serving(node, dir)?)
}

/// The memory the operating system counts for process `id`, in KiB.
fn resident_kib(id: u32) -> TestResult<u64> {
    let output = Command::new("ps")
        .args(["-o", "rss=", "-p"])
        .arg(id.to_string())
        .output()?;
    Ok(String::from_utf8(output.stdout)?.trim().parse()?)
}

/// What the node holds once it held as much for two seconds: on a busy machine
/// its connections go idle later, and its allocator returns later what they
/// gave back.
fn settled_kib(id: u32) -> TestResult<u64> {
    let until = Instant::now() + Duration::from_secs(60);
    let (mut held, mut same) = (resident_kib(id)?, 0);
    while same < 8 {
        if Instant::now() > until {
            return Err(format!("the node's memory does not settle: {held} KiB").into());
        }
        std::thread::sleep(Duration::from_millis(250));
        let now = resident_kib(id)?;
        if now.abs_diff(held) <= SETTLED_KIB {
            same += 1;
        } else {
            (held, same) = (now, 0);
        }
    }
    resident_kib(id)
}

/// The client half: opens a round of connections, says how many it holds,
/// and waits for a line before the next round. It holds them all until
/// its standard input closes.
fn hold(port: &OsStr) -> TestResult {
    let port: u16 = port.to_str().ok_or("port is not text")?.parse()?;
    let mut held = Vec::new();
    let mut go_on = String::new();
    loop {
        for _ in 0..CONNECTIONS {
            held.push(served(port)?);
        }
        println!("HELD {}", held.len());
        std::io::stdout().flush()?;
        go_on.clear();
        if std::io::stdin().read_line(&mut go_on)? == 0 {
            break;
        }
    }
    drop(held);
    Ok(())
}

/// The client half as the test sees it.
struct ClientHalf {
    child: Child,
    said: Lines<BufReader<ChildStdout>>,
}

impl ClientHalf {
    fn start(port: u16) -> TestResult<Self> {
        let mut child = with_descriptors(std::env::current_exe()?.as_os_str(), DESCRIPTORS)
            .args(["--exact", NAME, "--nocapture"])
            .env(HELD_PORT, port.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let stdout = child.stdout.take().ok_or("no standard output")?;
        Ok(Self {
            child,
            said: BufReader::new(stdout).lines(),
        })
    }

    /// Waits until the client half holds `count` connections.
    fn holds(&mut self, count: u64) -> TestResult {
        let wanted = format!("HELD {count}");
        for line in self.said.by_ref() {
            if line?.trim() == wanted {
                return Ok(());
            }
        }
        Err(format!("the client half never held {count} connections").into())
    }

    /// Has the client half open its next round.
    fn next_round(&mut self) -> TestResult {
        let stdin = self.child.stdin.as_mut().ok_or("no standard input")?;
        stdin.write_all(b"\n")?;
        Ok(stdin.flush()?)
    }

    fn end(mut self) {
        drop(self.child.stdin.take());
        let _killed = self.child.kill();
        let _waited = self.child.wait();
    }
}

/// How many KiB the node grew by for a second round of connections.
fn grown_kib(node: &Child, client: &mut ClientHalf) -> TestResult<u64> {
    client.holds(CONNECTIONS)?;
    let before = settled_kib(node.id())?;
    client.next_round()?;
    client.holds(CONNECTIONS.saturating_mul(2))?;
    Ok(settled_kib(node.id())?.saturating_sub(before))
}

#[test]
fn an_idle_connection_costs_the_node_little_memory() -> TestResult {
    if let Some(port) = std::env::var_os(HELD_PORT) {
        return hold(&port);
    }
    let dir = data_dir("idle-connections")?;
    let (mut node, port) = node(&dir)?;
    let grown = ClientHalf::start(port).and_then(|mut client| {
        let grown = grown_kib(&node, &mut client);
        client.end();
        grown
    });
    let _killed = node.kill();
    let _waited = node.wait();
    std::fs::remove_dir_all(dir)?;
    let each = grown?
        .saturating_mul(1_024)
        .checked_div(CONNECTIONS)
        .ok_or("no connections")?;
    assert!(
        each <= MOST_BYTES_EACH,
        "one more idle connection cost the node {each} bytes, over {MOST_BYTES_EACH}"
    );
    Ok(())
}
