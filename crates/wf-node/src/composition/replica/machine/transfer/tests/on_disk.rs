//! When the finished Flows of a node are on disk: only then does an export
//! name them by parts, and how long a busy disk takes for it no test can know.

#[cfg(test)]
pub(super) mod probe {
    use std::io::{self, Write};
    use std::time::{Duration, Instant};

    use wf_ports::consensus::log::{Capture, SnapshotWrite};

    use super::super::super::export;
    use super::super::suite::{PAYLOAD, TestResult};
    use crate::composition::QueueNode;

    /// Longer than a busy disk takes to sync a few hundred Flows.
    const WAIT: Duration = Duration::from_secs(20);

    /// Keeps what an export holds in place and drops its parts.
    #[derive(Default)]
    struct InPlace(Vec<u8>);

    impl Write for InPlace {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl SnapshotWrite for InPlace {
        fn part(&mut self, _bytes: &[u8]) -> io::Result<Option<u64>> {
            Ok(Some(u64::MAX))
        }

        fn reuse(&mut self, _id: u64) -> io::Result<bool> {
            Ok(true)
        }
    }

    /// Whether an export of `node` holds the payload of one of its Flows in
    /// place. It is dropped as a failed one is, so a shard that wrote a part
    /// for it writes that again, and one that only named parts keeps them.
    fn in_memory(node: &QueueNode) -> TestResult<bool> {
        let router = node.router.as_ref().ok_or("running node router")?;
        let mut capture: Box<dyn Capture> = Box::new(export(router));
        let mut place = InPlace::default();
        capture.write_to(&mut place)?;
        let mut windows = place.0.windows(PAYLOAD.len());
        Ok(windows.any(|bytes| bytes == PAYLOAD))
    }

    /// Waits until every finished Flow of `node` is on disk. Each shard must
    /// have 64 or more, or its export holds them in place all the same.
    pub(in super::super) fn wait_for_disk(node: &QueueNode) -> TestResult {
        let started = Instant::now();
        while in_memory(node)? {
            if started.elapsed() > WAIT {
                return Err("finished Flows are not on disk".into());
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        Ok(())
    }
}
