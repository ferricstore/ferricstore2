//! The node's log: Elixir's levels, a queue that never holds a thread
//! back, and lines formatted where events happen.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use tracing_subscriber::fmt::MakeWriter;

use super::{Level, Queue, subscriber, write_lines};

#[test]
fn levels_are_read_with_elixir_s_spellings() {
    for (text, level) in [
        ("debug", Level::Debug),
        ("INFO", Level::Info),
        ("notice", Level::Info),
        ("warning", Level::Warning),
        ("Warn", Level::Warning),
        ("error", Level::Error),
    ] {
        assert_eq!(Level::parse(text), Ok(level), "{text}");
    }
    assert_eq!(
        Level::parse("verbose"),
        Err(
            "FERRICSTORE_LOG_LEVEL must be debug, info, notice, warning or error, not verbose"
                .to_owned()
        )
    );
}

#[test]
fn a_full_queue_drops_lines_without_waiting_and_counts_them() {
    let (queue, lines) = Queue::bounded(2);
    let started = Instant::now();
    for at in 0..5 {
        let mut line = queue.make_writer();
        std::io::Write::write_all(&mut line, format!("line {at}\n").as_bytes()).unwrap_or_default();
    }
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "a full queue does not hold the thread"
    );
    assert_eq!(queue.dropped.load(Ordering::Relaxed), 3);
    let dropped = std::sync::Arc::clone(&queue.dropped);
    drop(queue);
    let mut out = Vec::new();
    write_lines(&lines, &dropped, &mut out);
    assert_eq!(
        String::from_utf8_lossy(&out),
        "line 0\nferricstore2: 3 log lines were dropped: the log fell behind\nline 1\n"
    );
}

#[test]
fn events_are_lines_at_the_level_asked_and_openraft_s_errors() {
    // The lines events at a level make, `OpenRaft`'s among them.
    let logged = |level: Level| -> Vec<String> {
        let (queue, lines) = Queue::bounded(64);
        wf_test_support::events::heard(subscriber(level, queue), || {
            tracing::debug!("a debug event");
            tracing::info!(port = 6388, "an info event");
            tracing::warn!("a warning");
            tracing::info!(target: "openraft::core", "a vote request");
            tracing::warn!(target: "openraft::core", "a heartbeat failed");
            tracing::error!(target: "openraft::core", "a storage error");
        });
        lines
            .try_iter()
            .map(|line| String::from_utf8_lossy(&line).into_owned())
            .collect()
    };
    let info = logged(Level::Info);
    assert_eq!(info.len(), 3, "{info:?}");
    assert!(
        info.first()
            .is_some_and(|line| line.contains(" INFO ") && line.contains("an info event port=6388")),
        "{info:?}"
    );
    assert!(info.iter().all(|line| line.ends_with('\n')));
    assert!(
        !info
            .iter()
            .any(|line| line.contains("a vote request") || line.contains("a heartbeat failed"))
    );
    assert!(info.iter().any(|line| line.contains("a storage error")));
    let debug = logged(Level::Debug);
    assert_eq!(debug.len(), 6, "under debug, every event: {debug:?}");
    let error = logged(Level::Error);
    assert_eq!(error.len(), 1, "{error:?}");
}
