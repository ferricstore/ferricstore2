//! A node that has nothing left to do gives the system the memory it freed
//! (ADR-054): what it holds is what its guard goes by, and a node that kept
//! the memory of a burst would refuse new Flows with room for them. One that
//! has much to do does so soon, or what it freed counts beside what it takes
//! next (ADR-056).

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
    // Threads keep some for their next requests: 36 to 61 MiB in 70 runs on
    // GitHub's machines, and a little over 64 twice. A node whose allocator
    // gives nothing back keeps 146.
    let settled = before + 96 * 1024 * 1024;
    // The payloads go to disk first, which took a busy runner over ten.
    let until = Instant::now() + Duration::from_secs(30);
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

/// How soon a node started with `settings` has its allocator give back what is
/// free, in milliseconds; `None` when it was not told.
fn gives_back_after(settings: &[(&str, &str)]) -> TestResult<Option<String>> {
    let dir = data_dir("allocator")?;
    let (node, _line) = ready(&dir, false, settings)?;
    // The process the test started, however it came to its environment.
    let process = format!("/proc/{}", node.id());
    let told = std::fs::read(format!("{process}/environ"))?;
    let command = std::fs::read(format!("{process}/cmdline"))?;
    stop(node)?;
    let given = format!("--port\00\0--shards\02\0--data-dir\0{}\0", dir.display());
    std::fs::remove_dir_all(dir)?;
    assert!(command.ends_with(given.as_bytes()), "{command:?}");
    Ok(told
        .split(|byte| *byte == 0)
        .filter_map(|entry| std::str::from_utf8(entry).ok())
        .find_map(|entry| entry.strip_prefix("MIMALLOC_PURGE_DELAY="))
        .map(str::to_owned))
}

#[test]
fn a_node_that_keeps_to_its_memory_gives_back_soon_what_it_freed() -> TestResult {
    assert_eq!(gives_back_after(&[])?.as_deref(), Some("100"));
    let own = [("MIMALLOC_PURGE_DELAY", "7")];
    assert_eq!(gives_back_after(&own)?.as_deref(), Some("7"));
    let unwatched = [("FERRICSTORE_MAX_MEMORY", "0")];
    assert_eq!(gives_back_after(&unwatched)?, None);
    Ok(())
}
