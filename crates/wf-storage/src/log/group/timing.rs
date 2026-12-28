//! What a log tells of itself (ADR-051): how long its syncs take, what it
//! wrote and what waits. The log's writer alone changes the counts, so a
//! change is a load and a store, and no other thread's write.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use super::writer::Shared;

/// The longest sync each bucket but the last holds, in nanoseconds; the last
/// holds every longer one.
pub const SYNC_BOUNDS_NS: [u64; 14] = [
    100_000,
    250_000,
    500_000,
    1_000_000,
    2_500_000,
    5_000_000,
    10_000_000,
    25_000_000,
    50_000_000,
    100_000_000,
    250_000_000,
    500_000_000,
    1_000_000_000,
    2_500_000_000,
];

const BUCKETS: usize = SYNC_BOUNDS_NS.len() + 1;

/// What the writer counts.
#[derive(Default)]
pub(super) struct Timing {
    buckets: [AtomicU64; BUCKETS],
    total_ns: AtomicU64,
    written: AtomicU64,
}

/// Adds `more` to a count that only this thread changes.
fn add(count: &AtomicU64, more: u64) {
    let now = count.load(Ordering::Relaxed).saturating_add(more);
    count.store(now, Ordering::Relaxed);
}

impl Timing {
    /// Counts one write of `bytes` and its sync, which took `time` together.
    pub(super) fn synced(&self, time: Duration, bytes: u64) {
        let ns = u64::try_from(time.as_nanos()).unwrap_or(u64::MAX);
        let bucket = SYNC_BOUNDS_NS.partition_point(|most| *most < ns);
        if let Some(count) = self.buckets.get(bucket) {
            add(count, 1);
        }
        add(&self.total_ns, ns);
        add(&self.written, bytes);
    }
}

/// How many syncs took how long.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SyncTimes {
    /// How many each bucket holds, by [`SYNC_BOUNDS_NS`]; the last one's are
    /// longer than any bound.
    pub counts: [u64; BUCKETS],
    /// How long they took together, in nanoseconds.
    pub total_ns: u64,
}

/// What a log tells of itself at one moment.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LogReading {
    /// Whether it refuses every write: a write failed, or it was closed.
    pub failed: bool,
    /// Record bytes that wait to be written.
    pub queued_bytes: u64,
    /// Bytes written since it was opened.
    pub written_bytes: u64,
    /// Its writes with their syncs since it was opened.
    pub syncs: SyncTimes,
}

/// Reads what a log tells of itself. It does not keep the log open.
#[derive(Clone)]
pub struct LogGauge(pub(super) Arc<Shared>);

impl LogGauge {
    /// Whether the log refuses every write.
    #[must_use]
    pub fn failed(&self) -> bool {
        self.0.has_failed()
    }

    /// Record bytes that wait to be written.
    #[must_use]
    pub fn queued_bytes(&self) -> u64 {
        u64::try_from(self.0.queued_bytes()).unwrap_or(u64::MAX)
    }

    /// What the log tells of itself now.
    #[must_use]
    pub fn read(&self) -> LogReading {
        let timing = &self.0.timing;
        let read = |count: &AtomicU64| count.load(Ordering::Relaxed);
        LogReading {
            failed: self.failed(),
            queued_bytes: self.queued_bytes(),
            written_bytes: read(&timing.written),
            syncs: SyncTimes {
                counts: timing.buckets.each_ref().map(read),
                total_ns: read(&timing.total_ns),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use super::{BUCKETS, SYNC_BOUNDS_NS, Timing};

    #[test]
    fn a_sync_is_counted_in_the_first_bucket_that_holds_it() {
        let timing = Timing::default();
        for (ns, bucket) in [
            (0, 0),
            (100_000, 0),
            (100_001, 1),
            (2_500_000_000, BUCKETS - 2),
            (2_500_000_001, BUCKETS - 1),
        ] {
            let before = timing.buckets.each_ref().map(|c| c.load(Ordering::Relaxed));
            timing.synced(Duration::from_nanos(ns), 10);
            for (at, count) in timing.buckets.iter().enumerate() {
                let more = count.load(Ordering::Relaxed) - before[at];
                assert_eq!(more, u64::from(at == bucket), "{ns} ns, bucket {at}");
            }
        }
        assert!(SYNC_BOUNDS_NS.is_sorted());
        assert_eq!(timing.total_ns.load(Ordering::Relaxed), 5_000_200_002);
        assert_eq!(timing.written.load(Ordering::Relaxed), 50);
    }
}
