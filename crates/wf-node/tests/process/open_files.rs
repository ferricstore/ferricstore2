//! A node that may open no more files (ADR-039). Every connection is one,
//! and the operating system's limit is often under `--max-connections`
//! (1,024 against 10,000 by default). A listener that could not take a
//! connection used to end there: the node kept the connections it had and
//! took no other on that port until it was restarted. Each listener must
//! take connections again once the node can open files again: the
//! clients' port, the health port its supervisor probes, and the peer port
//! the other members of its group replicate through.
//!
//! The node starts under a shell that lets it hold few open files. For the
//! peer port it is a member of a group of two whose other member is not
//! running. Such a member answers no client before it reached its group
//! (ADR-063), so for the clients' port the node is on its own.

use std::ffi::OsStr;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::Child;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use super::{TestResult, data_dir, serving, started, with_descriptors};

/// Open files the node may hold: its own, about twenty, and a few
/// connections.
const DESCRIPTORS: &str = "48";
/// Connections opened at once on a listener: more than the node may hold,
/// whatever it holds of its own.
const TOO_MANY: usize = 64;
/// How soon a listener must take a connection once the node can open
/// files again.
const SOON: Duration = Duration::from_secs(5);

/// One test fills a node at a time: together they would hold more open
/// files than this process may (256 by default on macOS).
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

/// The ports the node under test listens on.
struct Ports {
    clients: u16,
    peers: u16,
    health: u16,
}

/// Five ports nothing listens on: the node's three, and the client and
/// peer ports of the member that is not running.
fn free_ports() -> TestResult<[u16; 5]> {
    let mut held = Vec::new();
    for _ in 0..5 {
        held.push(TcpListener::bind(("127.0.0.1", 0))?);
    }
    let mut ports = [0; 5];
    for (port, listener) in ports.iter_mut().zip(&held) {
        *port = listener.local_addr()?.port();
    }
    Ok(ports)
}

/// The node and its ports: on its own, or as the first member of a group
/// of two.
fn node(dir: &Path, grouped: bool) -> TestResult<(Child, Ports)> {
    let [clients, peers, health, other, others_peers] = free_ports()?;
    let members = format!("127.0.0.1:{clients}:{peers},127.0.0.1:{other}:{others_peers}");
    let binary = OsStr::new(env!("CARGO_BIN_EXE_ferricstore2"));
    let mut node = with_descriptors(binary, DESCRIPTORS);
    node.env("FERRICSTORE_NATIVE_PORT", clients.to_string())
        .env("FERRICSTORE_HEALTH_PORT", health.to_string());
    if grouped {
        node.env("FERRICSTORE_DISCOVERY", "static")
            .env("FERRICSTORE_CLUSTER_NODES", members)
            .env("FERRICSTORE_NODE_ID", "1")
            .env("FERRICSTORE_PEER_PORT", peers.to_string());
    }
    let (child, _line) = serving(node, dir)?;
    let ports = Ports {
        clients,
        peers,
        health,
    };
    Ok((child, ports))
}

/// What a new connection to `port` reads within `limit` of sending `said`;
/// nothing read is the node hanging up. `None` when it could not connect
/// or no answer came.
fn answer(port: u16, said: &[u8], limit: Duration) -> Option<Vec<u8>> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(limit)).ok()?;
    stream.write_all(said).ok()?;
    let mut answer = [0_u8; 24];
    let read = stream.read(&mut answer).ok()?;
    answer.get(..read).map(<[u8]>::to_vec)
}

/// Whether the node answers a new client's `PING` within `limit`.
fn pinged(port: u16, limit: Duration) -> bool {
    let mut ping = b"FSNP\x01\x00".to_vec();
    ping.extend_from_slice(&0_u32.to_be_bytes());
    ping.extend_from_slice(&0x0003_u16.to_be_bytes());
    ping.extend_from_slice(&1_u64.to_be_bytes());
    ping.extend_from_slice(&0_u32.to_be_bytes());
    answer(port, &ping, limit).is_some_and(|answer| answer.starts_with(b"FSNP"))
}

/// Whether the node answers a new liveness probe within `limit`.
fn probed(port: u16, limit: Duration) -> bool {
    let probe = b"GET /health/live HTTP/1.1\r\n\r\n";
    answer(port, probe, limit).is_some_and(|answer| answer.starts_with(b"HTTP/1.1 200"))
}

/// Whether the node takes a new peer within `limit`: it hangs up on one
/// whose first frame is longer than any it reads, which it can only do to
/// a connection it took.
fn heard(port: u16, limit: Duration) -> bool {
    answer(port, &[0xFF; 4], limit).is_some_and(|answer| answer.is_empty())
}

/// Opens more connections on `port` than the node may hold, closes them,
/// and fails unless the listener takes a connection again [`SOON`].
fn takes_again(port: u16, taken: fn(u16, Duration) -> bool) -> TestResult {
    if !taken(port, Duration::from_secs(2)) {
        return Err("the listener took no connection to begin with".into());
    }
    // A listener that ended refuses the rest; the last check says so.
    let filling: Vec<TcpStream> = (0..TOO_MANY)
        .filter_map(|_| TcpStream::connect(("127.0.0.1", port)).ok())
        .collect();
    if taken(port, Duration::from_millis(300)) {
        return Err("the node could still open files".into());
    }
    drop(filling);
    let deadline = Instant::now()
        .checked_add(SOON)
        .ok_or("deadline overflows")?;
    while Instant::now() < deadline {
        if taken(port, Duration::from_secs(1)) {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Err(
        format!("the listener took no connection {SOON:?} after the node could open files again")
            .into(),
    )
}

/// Runs [`takes_again`] against one listener of a node of its own.
fn filled(
    (tag, grouped): (&str, bool),
    port: fn(&Ports) -> u16,
    taken: fn(u16, Duration) -> bool,
) -> TestResult {
    let _alone = ONE_AT_A_TIME.lock().unwrap_or_else(PoisonError::into_inner);
    let dir = data_dir(tag)?;
    let (mut node, ports) = started(|| node(&dir, grouped))?;
    let outcome = takes_again(port(&ports), taken);
    let _killed = node.kill();
    let _waited = node.wait();
    std::fs::remove_dir_all(dir)?;
    outcome
}

#[test]
fn a_node_that_ran_out_of_open_files_takes_clients_again() -> TestResult {
    filled(("files-clients", false), |ports| ports.clients, pinged)
}

#[test]
fn a_node_that_ran_out_of_open_files_answers_probes_again() -> TestResult {
    filled(("files-health", true), |ports| ports.health, probed)
}

#[test]
fn a_node_that_ran_out_of_open_files_takes_its_peers_again() -> TestResult {
    filled(("files-peers", true), |ports| ports.peers, heard)
}
