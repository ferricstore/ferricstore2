//! A node that has nothing left to do gives the system the memory it freed
//! (ADR-054): what it holds is what its guard goes by, and a node that kept
//! the memory of a burst would refuse new Flows with room for them.

use std::time::{Duration, Instant};

use super::http::{DEFAULT, http_port, post};
use super::{TestResult, data_dir, ready, stop};

/// The bytes the process holds.
fn held(process: u32) -> TestResult<u64> {
    let status = std::fs::read_to_string(format!("/proc/{process}/status"))?;
    let resident = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|rest| rest.split_whitespace().next())
        .ok_or("the system does not say")?;
    Ok(resident.parse::<u64>()? * 1024)
}

#[test]
fn an_idle_node_gives_back_what_a_burst_freed() -> TestResult {
    let dir = data_dir("memory")?;
    let settings = [
        ("FERRICSTORE_HTTP_ENABLED", "true"),
        ("FERRICSTORE_HTTP_PORT", "0"),
    ];
    let (node, line) = ready(&dir, false, &settings)?;
    let port = http_port(&line).ok_or("no HTTP port")?;
    let before = held(node.id())?;
    // 96 MiB of payloads, which go to disk a second later.
    let payload = "x".repeat(512 * 1024);
    for number in 0..192 {
        let body = format!(
            r#"{{"commands":[["FLOW.CREATE","f-{number}","TYPE","t","PAYLOAD","{payload}"]]}}"#
        );
        let (status, answer) = post(port, Some(DEFAULT), &body)?;
        assert_eq!(status, 200, "{answer}");
    }
    let most = held(node.id())?;
    // Threads keep some for their next requests.
    let settled = before + 64 * 1024 * 1024;
    let until = Instant::now() + Duration::from_secs(10);
    let mut least = most;
    while Instant::now() < until && least > settled {
        std::thread::sleep(Duration::from_millis(200));
        least = least.min(held(node.id())?);
    }
    stop(node)?;
    std::fs::remove_dir_all(dir)?;
    assert!(
        least <= settled,
        "{before} bytes before the burst, {most} after it and never less than {least} since"
    );
    Ok(())
}
