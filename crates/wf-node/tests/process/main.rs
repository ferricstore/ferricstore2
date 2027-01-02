//! The node binary as a child process, as an application embedding it
//! starts it: told to (`--stop-with-stdin`), it stops once its standard
//! input closes, which the operating system does however the process that
//! started it ends, `kill -9` included, and the next node opens the same
//! data directory at once. Not told to, it keeps running, as a node a
//! service manager starts with no standard input must. A service manager
//! stops it with `SIGTERM` (or `SIGINT`): it tells its clients to go
//! (`GOAWAY`), waits for them up to its grace and exits cleanly (ADR-033).

#![forbid(unsafe_code)]

use std::ffi::OsStr;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

mod attached;
mod backup;
mod behind;
mod connections;
mod group;
mod group_backup;
mod http;
mod issued;
mod issued_reads;
mod issued_renewals;
mod issued_types;
mod issued_values;
mod issued_waits;
mod limited;
mod logins;
#[cfg(target_os = "linux")]
mod memory;
mod metrics;
mod open_files;
mod told;
mod upgrade;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

/// A fresh data directory; removed by the test that made it.
fn data_dir(tag: &str) -> TestResult<PathBuf> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let suffix = NEXT_DIR.fetch_add(1, Ordering::SeqCst);
    let path = std::env::temp_dir().join(format!(
        "wf-process-{}-{nanos}-{suffix}-{tag}",
        std::process::id()
    ));
    std::fs::create_dir(&path)?;
    Ok(path)
}

/// Starts the node on a free port and waits for its `READY` line; standard
/// input is a pipe this test holds.
fn start(dir: &Path, stop_with_stdin: bool) -> TestResult<Child> {
    launch(dir, stop_with_stdin, &[]).map(|(child, _)| child)
}

/// Starts the node with `settings` too, and the port it serves.
fn launch(
    dir: &Path,
    stop_with_stdin: bool,
    settings: &[(&str, &str)],
) -> TestResult<(Child, u16)> {
    with_port(ready(dir, stop_with_stdin, settings)?)
}

/// A started node with the port its `READY` line names.
fn with_port((mut child, line): (Child, String)) -> TestResult<(Child, u16)> {
    let port = line
        .strip_prefix("READY port=")
        .and_then(|rest| rest.split_whitespace().next())
        .and_then(|port| port.parse().ok());
    let Some(port) = port else {
        let _killed = child.kill();
        let _waited = child.wait();
        return Err(format!("the node did not start: {line:?}").into());
    };
    Ok((child, port))
}

/// Starts the node with `settings` too, and its `READY` line.
fn ready(
    dir: &Path,
    stop_with_stdin: bool,
    settings: &[(&str, &str)],
) -> TestResult<(Child, String)> {
    let mut node = Command::new(env!("CARGO_BIN_EXE_ferricstore2"));
    node.args(["--port", "0", "--shards", "2"])
        .env(
            "FERRICSTORE_STOP_WITH_STDIN",
            if stop_with_stdin { "true" } else { "false" },
        )
        .envs(settings.iter().copied());
    serving(node, dir)
}

/// Starts `node` on `dir` and waits for its `READY` line; standard input
/// is a pipe this test holds.
fn serving(mut node: Command, dir: &Path) -> TestResult<(Child, String)> {
    let mut child = node
        .arg("--data-dir")
        .arg(dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let stdout = child.stdout.take().ok_or("no standard output")?;
    let mut line = String::new();
    BufReader::new(stdout).read_line(&mut line)?;
    if !line.starts_with("READY port=") {
        let _killed = child.kill();
        let _waited = child.wait();
        return Err(format!("the node did not start: {line:?}").into());
    }
    Ok((child, line))
}

/// What `start` started, tried again when it did not: a port chosen as free
/// may be another test's by the time the node binds it.
fn started<T>(mut start: impl FnMut() -> TestResult<T>) -> TestResult<T> {
    for _ in 0..4 {
        if let Ok(started) = start() {
            return Ok(started);
        }
    }
    start()
}

/// `program` under a shell that first lets it hold `descriptors` open
/// files: safe Rust cannot set that limit, and a shell can.
fn with_descriptors(program: &OsStr, descriptors: &str) -> Command {
    let mut command = Command::new("sh");
    command
        .args(["-c", "ulimit -n \"$0\" && exec \"$@\"", descriptors])
        .arg(program);
    command
}

/// The child's exit status once it exits within `limit`.
fn exited_within(child: &mut Child, limit: Duration) -> TestResult<Option<ExitStatus>> {
    let deadline = Instant::now()
        .checked_add(limit)
        .ok_or("deadline overflows")?;
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait()? {
            return Ok(Some(status));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Ok(None)
}

fn stop(mut child: Child) -> TestResult {
    child.kill()?;
    child.wait()?;
    Ok(())
}

#[test]
fn a_node_told_to_stops_when_its_standard_input_closes() -> TestResult {
    let dir = data_dir("stops")?;
    let mut node = start(&dir, true)?;
    drop(node.stdin.take());
    let status = exited_within(&mut node, Duration::from_secs(10))?;
    if status.is_none() {
        stop(node)?;
        return Err("still running 10 s after its standard input closed".into());
    }
    assert_eq!(status.map(|status| status.success()), Some(true));
    // The data directory is free again: the next node opens it at once.
    let next = start(&dir, true)?;
    stop(next)?;
    std::fs::remove_dir_all(dir)?;
    Ok(())
}

#[test]
fn a_node_not_told_to_keeps_running_when_its_standard_input_closes() -> TestResult {
    let dir = data_dir("keeps")?;
    let mut node = start(&dir, false)?;
    drop(node.stdin.take());
    let status = exited_within(&mut node, Duration::from_secs(2))?;
    stop(node)?;
    assert_eq!(status, None, "exited after its standard input closed");
    std::fs::remove_dir_all(dir)?;
    Ok(())
}

/// Sends the child `signal` (`TERM`, `INT`) as a service manager does.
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

/// A client connected to `port` that the node answered a `PING` on.
fn served(port: u16) -> TestResult<TcpStream> {
    let mut client = TcpStream::connect(("127.0.0.1", port))?;
    client.set_read_timeout(Some(Duration::from_secs(10)))?;
    let mut ping = b"FSNP\x01\x00".to_vec();
    ping.extend_from_slice(&0_u32.to_be_bytes());
    ping.extend_from_slice(&0x0003_u16.to_be_bytes());
    ping.extend_from_slice(&1_u64.to_be_bytes());
    ping.extend_from_slice(&0_u32.to_be_bytes());
    client.write_all(&ping)?;
    assert_eq!(next_opcode(&mut client)?, 0x0003);
    Ok(client)
}

/// The opcode of the next frame the node sends `client`.
fn next_opcode(client: &mut TcpStream) -> TestResult<u16> {
    let mut header = [0_u8; 24];
    client.read_exact(&mut header)?;
    let field = |range: std::ops::Range<usize>| header.get(range).ok_or("short header");
    let mut body = vec![0; usize::try_from(u32::from_be_bytes(field(20..24)?.try_into()?))?];
    client.read_exact(&mut body)?;
    Ok(u16::from_be_bytes(field(10..12)?.try_into()?))
}

#[test]
fn a_node_sent_sigterm_tells_its_clients_to_go_and_exits_cleanly() -> TestResult {
    let dir = data_dir("sigterm")?;
    let (mut node, port) = launch(&dir, false, &[])?;
    let mut client = served(port)?;
    signal(&node, "TERM")?;
    let goaway = next_opcode(&mut client);
    drop(client);
    let status = exited_within(&mut node, Duration::from_secs(10))?;
    if status.is_none() {
        stop(node)?;
    }
    assert_eq!(goaway.ok(), Some(0x000A), "no GOAWAY before the stop");
    assert_eq!(
        status.map(|status| status.success()),
        Some(true),
        "{status:?}"
    );
    // The data directory is free again: the next node opens it at once.
    let next = start(&dir, false)?;
    stop(next)?;
    std::fs::remove_dir_all(dir)?;
    Ok(())
}

#[test]
fn a_node_whose_client_stays_exits_cleanly_once_its_grace_passed() -> TestResult {
    let dir = data_dir("grace")?;
    let (mut node, port) = launch(&dir, false, &[("FERRICSTORE_SHUTDOWN_GRACE_MS", "300")])?;
    let _client = served(port)?;
    signal(&node, "INT")?;
    let status = exited_within(&mut node, Duration::from_secs(10))?;
    if status.is_none() {
        stop(node)?;
    }
    assert_eq!(
        status.map(|status| status.success()),
        Some(true),
        "{status:?}"
    );
    std::fs::remove_dir_all(dir)?;
    Ok(())
}

/// The binary's exit status and standard output, run with `arguments` and
/// a setting it cannot read, which neither `--version` nor `--help` reads.
fn asked(arguments: &[&str]) -> TestResult<(ExitStatus, String)> {
    let output = Command::new(env!("CARGO_BIN_EXE_ferricstore2"))
        .args(arguments)
        .env("FERRICSTORE_NATIVE_PORT", "not a port")
        .stdin(Stdio::null())
        .output()?;
    Ok((output.status, String::from_utf8(output.stdout)?))
}

#[test]
fn the_binary_names_its_version() -> TestResult {
    let named = format!("ferricstore2 {}\n", env!("CARGO_PKG_VERSION"));
    for flag in ["--version", "-V"] {
        let (status, printed) = asked(&[flag])?;
        assert!(status.success(), "{flag}: {status}");
        assert_eq!(printed, named, "{flag}");
    }
    Ok(())
}

#[test]
fn the_binary_lists_its_flags_and_settings() -> TestResult {
    for flag in ["--help", "-h"] {
        let (status, printed) = asked(&["--port", "0", flag])?;
        assert!(status.success(), "{flag}: {status}");
        assert!(printed.starts_with("Usage: ferricstore2 [--flag value]..."));
        for line in ["--data-dir", "FERRICSTORE_DATA_DIR", "--version", "--help"] {
            assert!(printed.contains(line), "{flag} misses {line}:\n{printed}");
        }
    }
    Ok(())
}
