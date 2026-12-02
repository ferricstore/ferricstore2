//! A test process records its info events only when asked, each to a file
//! of its own, off the threads that emit them. A process of its own: the
//! recorder is the process's global subscriber.

#![forbid(unsafe_code)]

use std::path::Path;
use std::time::{Duration, Instant};

use wf_test_support::events::record_in;
use wf_test_support::resources::TestResources;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// The file at `path` once it holds `wanted`.
fn once_written(path: &Path, wanted: &str) -> TestResult<String> {
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        let text = std::fs::read_to_string(path)?;
        if text.contains(wanted) {
            return Ok(text);
        }
        if Instant::now() > until {
            return Err(format!("{} never held {wanted:?}: {text:?}", path.display()).into());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// `OpenRaft`'s info events reach the file with the thread that emitted
/// them (a group's runtime thread names its member); its debug events are
/// not even enabled, so its spans cost what they cost unrecorded; a second
/// call in the process records nothing more.
#[test]
fn a_recorded_process_writes_info_events_with_their_thread() -> TestResult {
    let root = TestResources::new()?;
    let path = record_in(root.path())?.ok_or("the process was not recorded")?;
    std::thread::Builder::new()
        .name("wf-group-3".to_owned())
        .spawn(|| {
            tracing::debug!(target: "openraft", "a debug event");
            tracing::info!(target: "openraft", "an election");
        })?
        .join()
        .map_err(|_| "the emitting thread failed")?;
    let text = once_written(&path, "an election")?;
    assert!(text.contains("wf-group-3"), "{text}");
    assert!(!text.contains("a debug event"), "{text}");
    assert!(!tracing::enabled!(target: "openraft", tracing::Level::DEBUG));
    let again = TestResources::new()?;
    assert_eq!(record_in(again.path())?, None);
    assert_eq!(std::fs::read_dir(again.path())?.count(), 0);
    Ok(())
}
