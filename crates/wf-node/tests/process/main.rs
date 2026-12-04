//! The node binary as a child process, as an application embedding it
//! starts it: told to (`--stop-with-stdin`), it stops once its standard
//! input closes, which the operating system does however the process that
//! started it ends, `kill -9` included, and the next node opens the same
//! data directory at once. Not told to, it keeps running, as a node a
//! service manager starts with no standard input must.

#![forbid(unsafe_code)]

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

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
    let mut child = Command::new(env!("CARGO_BIN_EXE_ferricstore2"))
        .args(["--data-dir"])
        .arg(dir)
        .args(["--port", "0", "--shards", "2"])
        .env(
            "FERRICSTORE_STOP_WITH_STDIN",
            if stop_with_stdin { "true" } else { "false" },
        )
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
    Ok(child)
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
