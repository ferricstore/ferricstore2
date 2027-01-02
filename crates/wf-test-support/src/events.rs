//! Test-process events, recorded only when asked (ADR-018). With
//! `WF_TEST_EVENTS` naming a directory, a test process records its info
//! events, `OpenRaft`'s elections among them, to a file of its own there,
//! each line naming the thread that emitted it: a replicated group's
//! runtime threads name its member. Unrecorded, an event costs one check
//! of the global level.

use std::cell::RefCell;
use std::fs::File;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Sender};
use std::sync::{LazyLock, Mutex, PoisonError};
use std::time::Duration;

use tracing::Dispatch;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::layer::SubscriberExt;

/// The variable naming the directory a test process records its events to.
pub const VARIABLE: &str = "WF_TEST_EVENTS";

/// How long a thread that asked for the recording waits, as it ends, for
/// the lines queued before it ended to be written: under stress the writer
/// fell 12 s behind, and a stalled disk holds a test no longer than this.
const DRAIN: Duration = Duration::from_secs(30);

/// At most how many queued messages the writer takes into one write.
const BATCH: usize = 4_096;

/// What the writer thread takes, in order.
enum Message {
    /// One formatted event.
    Line(Vec<u8>),
    /// Answered once every line queued before it was written.
    Written(Sender<()>),
}

/// One formatted event, handed to the recording's writer thread: under
/// stress, a member's thread that wrote the file itself waited tens of
/// milliseconds behind other processes' syncs, and lost its lease.
struct Line(Sender<Message>);

impl Write for Line {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        // A writer thread that is gone drops the line, not the emitting
        // thread's work.
        let _sent = self.0.send(Message::Line(bytes.to_vec()));
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Held by a thread that asked for the recording (a test's own thread)
/// until it ends: a failed test's process exits once its thread ended, and
/// lines still queued then were lost, the last ones before the failure.
struct Drain(Sender<Message>);

impl Drop for Drain {
    fn drop(&mut self) {
        let (written, answered) = mpsc::channel();
        if self.0.send(Message::Written(written)).is_ok() {
            let _waited = answered.recv_timeout(DRAIN);
        }
    }
}

thread_local! {
    static ENDS: RefCell<Option<Drain>> = const { RefCell::new(None) };
}

/// The calling thread waits for the recording's lines as it ends.
fn drain_as_it_ends(lines: &Sender<Message>) {
    // A thread already ending keeps no new waiter.
    let _kept = ENDS.try_with(|ends| {
        ends.borrow_mut()
            .get_or_insert_with(|| Drain(lines.clone()));
    });
}

/// Starts the thread that writes queued lines to `out`, in order: what
/// queued while it wrote goes in one write, since under stress each write
/// waits behind other processes' syncs.
fn writing(mut out: impl Write + Send + 'static) -> io::Result<Sender<Message>> {
    let (lines, taken) = mpsc::channel::<Message>();
    std::thread::Builder::new()
        .name("wf-test-events".to_owned())
        .spawn(move || {
            // After a failed write the file is left as it is; waiters are
            // still answered.
            let mut failed = false;
            let mut batch = Vec::new();
            let mut waiting = Vec::new();
            while let Ok(first) = taken.recv() {
                for message in std::iter::once(first).chain(taken.try_iter().take(BATCH)) {
                    match message {
                        Message::Line(line) => batch.extend_from_slice(&line),
                        Message::Written(answer) => waiting.push(answer),
                    }
                }
                if !failed {
                    failed = out.write_all(&batch).is_err();
                }
                batch.clear();
                for answer in waiting.drain(..) {
                    let _answered = answer.send(());
                }
            }
        })?;
    Ok(lines)
}

/// Records this process's events when [`VARIABLE`] names a directory; see
/// [`record_in`].
///
/// # Errors
/// As [`record_in`].
pub fn record_if_asked() -> io::Result<Option<PathBuf>> {
    match std::env::var_os(VARIABLE) {
        Some(directory) if !directory.is_empty() => record_in(Path::new(&directory)),
        _ => Ok(None),
    }
}

/// Records this process's info events to a file of its own in `directory`
/// (debug events stay disabled); its path, also written to standard error
/// so a failed test's output names it. Only the first call in a process
/// makes the file: later calls, and a process with another global
/// subscriber, get `None`. A thread that calls this while the process
/// records waits, as it ends, until the lines queued before then were
/// written (at most thirty seconds).
///
/// # Errors
/// The operating system's error when the directory or file cannot be made
/// or the writer thread cannot start.
pub fn record_in(directory: &Path) -> io::Result<Option<PathBuf>> {
    static RECORDING: Mutex<Option<Sender<Message>>> = Mutex::new(None);
    let mut recording = RECORDING.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(lines) = recording.as_ref() {
        drain_as_it_ends(lines);
        return Ok(None);
    }
    std::fs::create_dir_all(directory)?;
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let path = directory.join(format!("events-{}-{nanos}.log", std::process::id()));
    let lines = writing(File::create(&path)?)?;
    let writer = lines.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_thread_names(true)
        .with_max_level(tracing::Level::INFO)
        .with_writer(move || Line(writer.clone()))
        .finish();
    if tracing::subscriber::set_global_default(subscriber).is_err() {
        // Dropping the last sender ends the writer thread.
        drop(lines);
        std::fs::remove_file(&path)?;
        return Ok(None);
    }
    drain_as_it_ends(&lines);
    *recording = Some(lines);
    eprintln!("events recorded to {}", path.display());
    Ok(Some(path))
}

/// Runs `run`, whose events this thread gives to `subscriber`: every one of
/// them, whatever other tests of the process do meanwhile.
///
/// `tracing` decides once for each line of code who wants its events. With one
/// listener in the process it asks only the thread that comes by first, and
/// when that is another test's, which listens to nothing, the line is off for
/// everybody. With two it asks every listener, so a second one stays, which
/// wants nothing itself.
pub fn heard<T>(subscriber: impl Into<Dispatch>, run: impl FnOnce() -> T) -> T {
    static SECOND: LazyLock<Dispatch> =
        LazyLock::new(|| Dispatch::new(tracing_subscriber::registry().with(LevelFilter::OFF)));
    LazyLock::force(&SECOND);
    tracing::dispatcher::with_default(&subscriber.into(), run)
}

#[cfg(test)]
mod tests;
