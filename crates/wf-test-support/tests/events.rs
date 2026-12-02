//! A test process records its info events only when asked, each to a file
//! of its own, off the threads that emit them. A process of its own: the
//! recorder is the process's global subscriber.

#![forbid(unsafe_code)]

use wf_test_support::events::record_in;
use wf_test_support::resources::TestResources;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// How many events the emitting thread sends.
const EVENTS: usize = 10_000;

/// `OpenRaft`'s info events reach the file with the thread that emitted
/// them (a group's runtime thread names its member), every one of them by
/// the time a thread that asked for the recording ends: a failed test's
/// process exits once its thread ended, and lines still queued were lost.
/// Its debug events are not even enabled, so its spans cost what they cost
/// unrecorded; a second recording makes no second file.
#[test]
fn a_recorded_process_writes_info_events_with_their_thread() -> TestResult {
    let root = TestResources::new()?;
    let path = record_in(root.path())?.ok_or("the process was not recorded")?;
    let directory = root.path().to_path_buf();
    std::thread::Builder::new()
        .name("wf-group-3".to_owned())
        .spawn(move || -> std::io::Result<Option<std::path::PathBuf>> {
            let again = record_in(&directory)?;
            tracing::debug!(target: "openraft", "a debug event");
            for round in 0..EVENTS {
                tracing::info!(target: "openraft", round, "an election");
            }
            Ok(again)
        })?
        .join()
        .map_err(|_| "the emitting thread failed")??;
    // What the file held as the thread ended, not what the writer adds
    // while it is read.
    let ended = usize::try_from(std::fs::metadata(&path)?.len())?;
    let bytes = std::fs::read(&path)?;
    let text = String::from_utf8_lossy(bytes.get(..ended).unwrap_or(&bytes));
    assert_eq!(text.matches("an election").count(), EVENTS);
    assert!(
        text.contains("wf-group-3"),
        "{}",
        text.lines().next().unwrap_or("")
    );
    assert!(!text.contains("a debug event"));
    assert!(!tracing::enabled!(target: "openraft", tracing::Level::DEBUG));
    let again = TestResources::new()?;
    assert_eq!(record_in(again.path())?, None);
    assert_eq!(std::fs::read_dir(again.path())?.count(), 0);
    Ok(())
}
