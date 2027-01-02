//! A node told to stop as soon as it can be (ADR-033).

use std::process::{Command, Stdio};
use std::time::Duration;

use super::{TestResult, data_dir, exited_within, stop};

/// What waits for the node to say that it is ready stops it from then on as it
/// stops any other. A signal before the node watched for one ended the process
/// where it was.
#[test]
fn a_node_stopped_as_soon_as_it_is_ready_exits_cleanly() -> TestResult {
    for _ in 0..8 {
        let dir = data_dir("ready")?;
        let mut node = Command::new(env!("CARGO_BIN_EXE_ferricstore2"))
            .args(["--port", "0", "--shards", "2", "--data-dir"])
            .arg(&dir)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        // It waits for the line already, and signals without starting a program.
        let line = node.stdout.take().ok_or("no standard output")?;
        let told = Command::new("sh")
            .args(["-c", "read -r line && kill -TERM \"$0\" && echo \"$line\""])
            .arg(node.id().to_string())
            .stdin(line)
            .output()?;
        let status = exited_within(&mut node, Duration::from_secs(10))?;
        if status.is_none() {
            stop(node)?;
        }
        std::fs::remove_dir_all(dir)?;
        let line = String::from_utf8_lossy(&told.stdout).into_owned();
        assert!(line.starts_with("READY port="), "{line:?}");
        assert!(
            status.is_some_and(|status| status.success()),
            "{status:?} after {line:?}"
        );
    }
    Ok(())
}
