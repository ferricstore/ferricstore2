use std::io::{self, Write};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use super::{Line, drain_as_it_ends, writing};

/// A writer that takes a millisecond a line, as a loaded disk can.
struct Slow(Arc<Mutex<Vec<u8>>>);

impl Write for Slow {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        std::thread::sleep(Duration::from_millis(1));
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A failed test's process exits once its thread ended, and lines still
/// queued for the writer were lost: the last events before the failure,
/// the ones that explain it. A thread that asked for the recording ends
/// only once the lines it queued were written.
#[test]
fn a_thread_that_asked_ends_once_its_lines_are_written() -> io::Result<()> {
    let written = Arc::new(Mutex::new(Vec::new()));
    let lines = writing(Slow(Arc::clone(&written)))?;
    let queued = lines.clone();
    std::thread::spawn(move || -> io::Result<()> {
        drain_as_it_ends(&queued);
        for _ in 0..100 {
            Line(queued.clone()).write_all(b"line\n")?;
        }
        Ok(())
    })
    .join()
    .map_err(|_| io::Error::other("the emitting thread failed"))??;
    let text = written
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    assert_eq!(
        text.split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .count(),
        100
    );
    Ok(())
}
