//! The node's log (ADR-031): the events the node's threads emit, at the
//! level `FERRICSTORE_LOG_LEVEL` names (Elixir's levels), each formatted on
//! the thread that emits it and written to standard error by a thread of
//! its own. A thread that logs never waits on a terminal, a pipe or a slow
//! disk: under stress, test members that wrote their own lines lost their
//! leases (ADR-018). A line that finds the queue full is dropped and
//! counted, and the count is written once the writer catches up.
//! `OpenRaft`'s events are kept to errors (its warnings repeat with every
//! heartbeat to an unreachable member, ten a second), all of them under
//! `debug`; the node logs each member's leader changes itself.

use std::io::{self, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};

use tracing::Subscriber;
use tracing_subscriber::filter::{LevelFilter, Targets};
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::SubscriberExt;

/// The most lines waiting for the writer.
const QUEUE: usize = 16_384;

/// How much the node logs: Elixir's levels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Level {
    /// Everything, `OpenRaft`'s events included.
    Debug,
    /// What the node did: the default.
    Info,
    /// What went wrong but did not stop the node.
    Warning,
    /// Failures only.
    Error,
}

impl Level {
    /// The level `text` names, as Elixir reads `FERRICSTORE_LOG_LEVEL`:
    /// `debug`, `info`, `notice` (`info` here), `warning` or `warn`,
    /// `error`, in any case.
    ///
    /// # Errors
    /// Any other text; Elixir takes it as `info`.
    pub fn parse(text: &str) -> Result<Self, String> {
        match text.trim().to_ascii_lowercase().as_str() {
            "debug" => Ok(Self::Debug),
            "info" | "notice" => Ok(Self::Info),
            "warning" | "warn" => Ok(Self::Warning),
            "error" => Ok(Self::Error),
            _ => Err(format!(
                "FERRICSTORE_LOG_LEVEL must be debug, info, notice, warning or error, not {text}"
            )),
        }
    }

    const fn filter(self) -> LevelFilter {
        match self {
            Self::Debug => LevelFilter::DEBUG,
            Self::Info => LevelFilter::INFO,
            Self::Warning => LevelFilter::WARN,
            Self::Error => LevelFilter::ERROR,
        }
    }

    /// `OpenRaft`'s level: errors unless everything is asked for.
    const fn openraft(self) -> LevelFilter {
        match self {
            Self::Debug => LevelFilter::DEBUG,
            Self::Info | Self::Warning | Self::Error => LevelFilter::ERROR,
        }
    }
}

/// The lines on their way to the writer, and how many found it full.
#[derive(Clone)]
struct Queue {
    sender: SyncSender<Vec<u8>>,
    dropped: Arc<AtomicU64>,
}

impl Queue {
    /// A queue of at most `lines` lines, and its other end.
    fn bounded(lines: usize) -> (Self, Receiver<Vec<u8>>) {
        let (sender, receiver) = mpsc::sync_channel(lines);
        let queue = Self {
            sender,
            dropped: Arc::new(AtomicU64::new(0)),
        };
        (queue, receiver)
    }
}

/// One event's line, queued as the event ends.
struct Line {
    text: Vec<u8>,
    queue: Queue,
}

impl Write for Line {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.text.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for Line {
    fn drop(&mut self) {
        if self.text.is_empty() {
            return;
        }
        let text = std::mem::take(&mut self.text);
        if let Err(TrySendError::Full(_)) = self.queue.sender.try_send(text) {
            self.queue.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl<'a> MakeWriter<'a> for Queue {
    type Writer = Line;

    fn make_writer(&'a self) -> Self::Writer {
        Line {
            text: Vec::new(),
            queue: self.clone(),
        }
    }
}

/// Writes each queued line to `out`, and after it how many were dropped
/// since the last, until every sender is gone.
fn write_lines(lines: &Receiver<Vec<u8>>, dropped: &AtomicU64, out: &mut impl Write) {
    for line in lines {
        // A log that cannot be written has nowhere to say so.
        let _written = out.write_all(&line);
        let missed = dropped.swap(0, Ordering::Relaxed);
        if missed > 0 {
            let note =
                format!("ferricstore2: {missed} log lines were dropped: the log fell behind\n");
            let _written = out.write_all(note.as_bytes());
        }
        let _flushed = out.flush();
    }
}

/// The node's subscriber: lines at `level` into `queue`.
fn subscriber(level: Level, queue: Queue) -> impl Subscriber + Send + Sync {
    let targets = Targets::new()
        .with_target("openraft", level.openraft())
        .with_default(level.filter());
    let lines = tracing_subscriber::fmt::layer()
        .with_ansi(false)
        .with_writer(queue);
    tracing_subscriber::registry().with(lines).with(targets)
}

/// Starts the node's log at `level`: its writer thread, then the
/// subscriber every thread's events go to.
///
/// # Errors
/// The writer thread did not start, or the process has a subscriber.
pub fn start(level: Level) -> Result<(), String> {
    let (queue, lines) = Queue::bounded(QUEUE);
    let dropped = Arc::clone(&queue.dropped);
    super::spawn("wf-log".to_owned(), move || {
        write_lines(&lines, &dropped, &mut io::stderr());
    })
    .ok_or("the log's writer thread did not start")?;
    tracing::subscriber::set_global_default(subscriber(level, queue))
        .map_err(|error| format!("the log did not start: {error}"))
}

#[cfg(test)]
mod tests;
