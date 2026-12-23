//! `GET /metrics` on the health port (ADR-051): what a node did and how it
//! stands, in Prometheus' text format, with no name of a Flow in it.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::Child;
use std::time::{Duration, Instant};

use super::http::{DEFAULT, http_port, post};
use super::{TestResult, data_dir, ready, served, started, stop};

/// The media type Prometheus reads the format by.
const MEDIA_TYPE: &str = "Content-Type: text/plain; version=0.0.4; charset=utf-8";

/// A port nothing listens on.
fn free_port() -> TestResult<u16> {
    Ok(TcpListener::bind(("127.0.0.1", 0))?.local_addr()?.port())
}

/// The node's whole answer to `pieces`, sent one after the other.
fn exchange(port: u16, pieces: &[&[u8]]) -> TestResult<String> {
    let mut stream = TcpStream::connect(("127.0.0.1", port))?;
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(Duration::from_secs(20)))?;
    for (index, piece) in pieces.iter().enumerate() {
        if index > 0 {
            std::thread::sleep(Duration::from_millis(100));
        }
        stream.write_all(piece)?;
    }
    let mut answer = String::new();
    stream.read_to_string(&mut answer)?;
    Ok(answer)
}

/// The page's lines, once its head says it is one.
fn page(port: u16) -> TestResult<String> {
    let answer = exchange(port, &[b"GET /metrics HTTP/1.1\r\nHost: node\r\n\r\n"])?;
    let (head, body) = answer.split_once("\r\n\r\n").ok_or("no head")?;
    assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
    assert!(head.contains(MEDIA_TYPE), "{head}");
    assert!(
        head.contains(&format!("Content-Length: {}", body.len())),
        "{head}"
    );
    Ok(body.to_owned())
}

/// A page read as Prometheus reads it: each sample's value by its name and
/// labels. Every sample comes after its family's `HELP` and `TYPE`, each
/// given once, and none is given twice.
fn samples(page: &str) -> TestResult<BTreeMap<String, f64>> {
    let mut kinds: BTreeMap<&str, &str> = BTreeMap::new();
    let mut helped = BTreeSet::new();
    let mut samples = BTreeMap::new();
    assert!(page.ends_with('\n'), "the last line has no end");
    for line in page.lines() {
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let (name, help) = rest.split_once(' ').ok_or(format!("no help: {line}"))?;
            assert!(!help.is_empty() && helped.insert(name), "{line}");
        } else if let Some(rest) = line.strip_prefix("# TYPE ") {
            let (name, kind) = rest.split_once(' ').ok_or(format!("no kind: {line}"))?;
            assert!(helped.contains(name), "{line}");
            assert_eq!(kinds.insert(name, kind), None, "{line}");
        } else {
            let (series, value) = line.rsplit_once(' ').ok_or(format!("no value: {line}"))?;
            let name = series.split('{').next().unwrap_or_default();
            let family = ["_bucket", "_sum", "_count"]
                .iter()
                .find_map(|suffix| name.strip_suffix(suffix))
                .filter(|family| kinds.get(family) == Some(&"histogram"))
                .unwrap_or(name);
            let kind = kinds.get(family).ok_or(format!("no kind before {line}"))?;
            assert_eq!(*kind == "counter", name.ends_with("_total"), "{line}");
            let again = samples.insert(series.to_owned(), value.parse()?);
            assert_eq!(again, None, "{line}");
        }
    }
    Ok(samples)
}

/// The sum of the samples named `name`, over their labels.
fn total(samples: &BTreeMap<String, f64>, name: &str) -> f64 {
    samples
        .iter()
        .filter(|(series, _)| series.split('{').next() == Some(name))
        .map(|(_, value)| value)
        .sum()
}

/// Checks one sample.
fn is(samples: &BTreeMap<String, f64>, series: &str, value: f64) {
    let found = samples.get(series).copied();
    assert!(
        found.is_some_and(|found| (found - value).abs() < 1e-9),
        "{series} is {found:?}, not {value}, in {samples:#?}"
    );
}

/// Checks what the listeners tell once each took one connection, and HTTP
/// answered one request.
fn connections(samples: &BTreeMap<String, f64>) {
    for (series, value) in [
        ("ferricstore_connections{listener=\"native\"}", 1.0),
        (
            "ferricstore_connections_limit{listener=\"native\"}",
            10_000.0,
        ),
        (
            "ferricstore_connections_accepted_total{listener=\"native\"}",
            1.0,
        ),
        (
            "ferricstore_connections_accepted_total{listener=\"http\"}",
            1.0,
        ),
        ("ferricstore_http_requests_total{status=\"200\"}", 1.0),
    ] {
        is(samples, series, value);
    }
}

/// Checks the log's histogram: a sync is in every bucket from the first that
/// holds it on.
fn syncs(samples: &BTreeMap<String, f64>) -> TestResult {
    let mut buckets: Vec<(f64, f64)> = Vec::new();
    let named = "ferricstore_log_sync_duration_seconds_bucket{le=\"";
    for (series, count) in samples {
        if let Some(rest) = series.strip_prefix(named) {
            let most = rest.strip_suffix("\"}").ok_or("no bound")?;
            buckets.push((most.parse()?, *count));
        }
    }
    buckets.sort_by(|left, right| left.0.total_cmp(&right.0));
    assert!(buckets.len() > 5, "{buckets:?}");
    assert!(buckets.is_sorted_by(|a, b| a.1 <= b.1), "{buckets:?}");
    let (most, all) = buckets.last().copied().ok_or("no bucket")?;
    assert!(most.is_infinite() && all >= 1.0, "{buckets:?}");
    is(samples, "ferricstore_log_sync_duration_seconds_count", all);
    Ok(())
}

/// Asks for the page until `enough` says so; its samples then.
fn eventually(
    port: u16,
    enough: impl Fn(&BTreeMap<String, f64>) -> bool,
) -> TestResult<BTreeMap<String, f64>> {
    let until = Instant::now() + Duration::from_secs(20);
    loop {
        let read = samples(&page(port)?)?;
        if enough(&read) {
            return Ok(read);
        }
        if Instant::now() > until {
            return Err(format!("never came: {read:#?}").into());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Runs `check` against a node with a health port and `settings`: the node,
/// the ports of its clients, its health and HTTP, if any.
fn with_node(
    dir: &Path,
    settings: &[(&str, &str)],
    check: impl FnOnce(&mut Child, (u16, u16, Option<u16>)) -> TestResult,
) -> TestResult {
    let (health, (mut node, line)) = started(|| {
        let health = free_port()?;
        let text = health.to_string();
        let mut given = vec![("FERRICSTORE_HEALTH_PORT", text.as_str())];
        given.extend_from_slice(settings);
        Ok((health, ready(dir, false, &given)?))
    })?;
    let native = line
        .strip_prefix("READY port=")
        .and_then(|rest| rest.split_whitespace().next())
        .and_then(|port| port.parse().ok())
        .ok_or("no port")?;
    let checked = check(&mut node, (native, health, http_port(&line)));
    stop(node)?;
    checked
}

/// Runs `commands` over HTTP, each answered well.
fn run(port: u16, commands: &str) -> TestResult<String> {
    let body = format!(r#"{{"commands":[{commands}]}}"#);
    let (status, answer) = post(port, Some(DEFAULT), &body)?;
    assert_eq!(status, 200, "{answer}");
    assert!(!answer.contains(r#""status":"error""#), "{answer}");
    Ok(answer)
}

#[test]
fn a_node_tells_what_it_did_and_how_it_stands() -> TestResult {
    let root = data_dir("metrics")?;
    let backups = root.join("backups");
    std::fs::create_dir(&backups)?;
    let backups = backups.to_string_lossy().into_owned();
    let settings = [
        ("FERRICSTORE_HTTP_ENABLED", "true"),
        ("FERRICSTORE_HTTP_PORT", "0"),
        ("FERRICSTORE_BACKUP_DIR", backups.as_str()),
        ("FERRICSTORE_BACKUP_SYNC_MS", "500"),
    ];
    with_node(
        &root.join("data"),
        &settings,
        |_node, (native, health, http)| {
            let http = http.ok_or("no HTTP port")?;
            run(
                http,
                r#"["FLOW.CREATE","very-secret-1","TYPE","secret-type","STATE","queued"],
               ["FLOW.CREATE","very-secret-2","TYPE","secret-type","STATE","queued"],
               ["FLOW.CREATE","very-secret-3","TYPE","secret-type","STATE","queued"],
               ["FLOW.CLAIM_DUE","secret-type","WORKER","secret-worker","LIMIT","1"]"#,
            )?;
            let _held = served(native)?;
            let text = page(health)?;
            assert!(!text.contains("secret"), "a Flow is named:\n{text}");
            let read = eventually(health, |read| {
                total(read, "ferricstore_backup_base_timestamp_seconds") > 0.0
            })?;
            let is = |series: &str, value: f64| is(&read, series, value);
            let version = env!("CARGO_PKG_VERSION");
            is(
                &format!("ferricstore_build_info{{version=\"{version}\"}}"),
                1.0,
            );
            is("ferricstore_ready", 1.0);
            is("ferricstore_flow_events_total{event=\"created\"}", 3.0);
            is("ferricstore_flow_events_total{event=\"claimed\"}", 1.0);
            is("ferricstore_flow_events_total{event=\"completed\"}", 0.0);
            is("ferricstore_flow_events_total{event=\"reclaimed\"}", 0.0);
            is("ferricstore_flow_events_total{event=\"expired\"}", 0.0);
            is("ferricstore_busy_refusals_total{work=\"new\"}", 0.0);
            is("ferricstore_log_failed", 0.0);
            is("ferricstore_backup_failing", 0.0);
            connections(&read);
            // Each of the node's two shards has its own.
            for shard in ["0", "1"] {
                for name in [
                    "ferricstore_flows_waiting",
                    "ferricstore_flows_leased",
                    "ferricstore_oldest_due_age_seconds",
                    "ferricstore_shard_backlog_items",
                ] {
                    let series = format!("{name}{{shard=\"{shard}\"}}");
                    assert!(read.contains_key(&series), "no {series} in {read:#?}");
                }
            }
            for (name, value) in [
                ("ferricstore_flows_waiting", 2.0),
                ("ferricstore_flows_leased", 1.0),
            ] {
                let found = total(&read, name);
                assert!((found - value).abs() < 1e-9, "{name} is {found}");
            }
            // The Flows waited since they were made, some moments ago.
            let oldest = total(&read, "ferricstore_oldest_due_age_seconds");
            assert!(oldest > 0.0 && oldest < 60.0, "{oldest}");
            syncs(&read)?;
            for name in [
                "ferricstore_log_sync_duration_seconds_sum",
                "ferricstore_log_written_bytes_total",
                "ferricstore_disk_bytes",
                "ferricstore_snapshot_timestamp_seconds",
                "process_start_time_seconds",
                "ferricstore_backup_timestamp_seconds",
            ] {
                assert!(total(&read, name) > 0.0, "{name} in {read:#?}");
            }
            assert!(read.contains_key("ferricstore_disk_bytes{store=\"log\"}"));
            // On its own it is in no group.
            assert!(
                !read
                    .keys()
                    .any(|series| series.starts_with("ferricstore_group_")),
                "{read:#?}"
            );
            Ok(())
        },
    )?;
    std::fs::remove_dir_all(root)?;
    Ok(())
}

/// A client's headers may come in pieces and be longer than a probe's: a
/// socket closed with some of them unread is reset, and the page cut short.
#[test]
fn a_long_request_gets_the_whole_page() -> TestResult {
    let dir = data_dir("metrics-long")?;
    with_node(&dir, &[], |_node, (_, health, _)| {
        let long = format!("X-Long: {}\r\n", "x".repeat(3_000));
        for _ in 0..20 {
            let answer = exchange(
                health,
                &[
                    b"GET /metrics HTTP/1.1\r\n",
                    long.as_bytes(),
                    b"Host: node\r\n\r\n",
                ],
            )?;
            let (_, body) = answer.split_once("\r\n\r\n").ok_or("no head")?;
            assert!(!samples(body)?.is_empty());
        }
        // The probes are answered as before.
        let live = exchange(health, &[b"GET /health/live HTTP/1.1\r\n"])?;
        assert!(live.starts_with("HTTP/1.1 200 OK\r\n"), "{live}");
        let other = exchange(health, &[b"GET /metric HTTP/1.1\r\n\r\n"])?;
        assert!(other.starts_with("HTTP/1.1 404 Not Found\r\n"), "{other}");
        Ok(())
    })?;
    std::fs::remove_dir_all(dir)?;
    Ok(())
}
