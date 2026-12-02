//! Test-process events, recorded only when asked (ADR-018). With
//! `WF_TEST_EVENTS` naming a directory, a test process records its info
//! events, `OpenRaft`'s elections among them, to a file of its own there,
//! each line naming the thread that emitted it: a replicated group's
//! runtime threads name its member. Unrecorded, an event costs one check
//! of the global level.

use std::fs::File;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Sender};
use std::sync::{Mutex, PoisonError};

/// The variable naming the directory a test process records its events to.
pub const VARIABLE: &str = "WF_TEST_EVENTS";

/// One formatted event, handed to the recording's writer thread: under
/// stress, a member's thread that wrote the file itself waited tens of
/// milliseconds behind other processes' syncs, and lost its lease.
struct Line(Sender<Vec<u8>>);

impl Write for Line {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        // A writer thread that stopped on a failed write drops the line,
        // not the emitting thread's work.
        let _sent = self.0.send(bytes.to_vec());
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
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
/// records: later calls, and a process with another global subscriber,
/// get `None`.
///
/// # Errors
/// The operating system's error when the directory or file cannot be made
/// or the writer thread cannot start.
pub fn record_in(directory: &Path) -> io::Result<Option<PathBuf>> {
    static RECORDING: Mutex<bool> = Mutex::new(false);
    let mut recording = RECORDING.lock().unwrap_or_else(PoisonError::into_inner);
    if *recording {
        return Ok(None);
    }
    std::fs::create_dir_all(directory)?;
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let path = directory.join(format!("events-{}-{nanos}.log", std::process::id()));
    let mut file = File::create(&path)?;
    let (lines, written) = mpsc::channel::<Vec<u8>>();
    std::thread::Builder::new()
        .name("wf-test-events".to_owned())
        .spawn(move || {
            for line in written {
                if file.write_all(&line).is_err() {
                    return;
                }
            }
        })?;
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_thread_names(true)
        .with_max_level(tracing::Level::INFO)
        .with_writer(move || Line(lines.clone()))
        .finish();
    // A refused subscriber drops its sender, which ends the writer thread.
    if tracing::subscriber::set_global_default(subscriber).is_err() {
        std::fs::remove_file(&path)?;
        return Ok(None);
    }
    *recording = true;
    eprintln!("events recorded to {}", path.display());
    Ok(Some(path))
}
