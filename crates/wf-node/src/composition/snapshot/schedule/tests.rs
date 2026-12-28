//! The waits between failed snapshots: each failure in a row doubles them up
//! to the longest, and a snapshot taken starts them again. And the snapshots
//! a node short of disk takes sooner (ADR-054).

#[cfg(test)]
mod suite {
    use std::time::{Duration, Instant};

    use super::super::{Backoff, LONGEST_WAIT, Last};
    use crate::composition::{QueueNode, QueueNodeConfig};

    const CHECK: Duration = Duration::from_millis(250);

    /// The attempts made over `minutes` of checks when every one fails.
    fn attempts(minutes: u64) -> u32 {
        let start = Instant::now();
        let mut backoff = Backoff::default();
        let mut tries = 0;
        for tick in 0..minutes * 60 * 4 {
            let now = start + CHECK * u32::try_from(tick).unwrap_or(u32::MAX);
            if backoff.ready(now) {
                tries += 1;
                backoff.failed(now, CHECK);
            }
        }
        tries
    }

    #[test]
    fn each_failure_in_a_row_doubles_the_wait_up_to_the_longest() {
        let mut backoff = Backoff::default();
        let now = Instant::now();
        let waits: Vec<Duration> = (0..12).map(|_| backoff.failed(now, CHECK)).collect();
        let seconds: Vec<f64> = waits.iter().map(Duration::as_secs_f64).collect();
        assert_eq!(
            seconds,
            [
                0.25, 0.5, 1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 60.0, 60.0, 60.0, 60.0
            ]
        );
        assert_eq!(waits.last(), Some(&LONGEST_WAIT));
    }

    #[test]
    fn ten_minutes_of_failures_make_a_few_attempts() {
        let tries = attempts(10);
        assert!(
            (15..=20).contains(&tries),
            "{tries} attempts in 10 minutes, not 2,400"
        );
    }

    #[test]
    fn no_attempt_is_ready_before_its_wait_is_over() {
        let mut backoff = Backoff::default();
        let now = Instant::now();
        assert!(backoff.ready(now), "the first attempt is not waited for");
        let wait = backoff.failed(now, 4 * CHECK);
        assert!(!backoff.ready(now + wait.saturating_sub(Duration::from_millis(1))));
        assert!(backoff.ready(now + wait));
    }

    #[test]
    fn a_snapshot_taken_starts_the_waits_again() {
        let mut backoff = Backoff::default();
        let now = Instant::now();
        for _ in 0..6 {
            backoff.failed(now, CHECK);
        }
        backoff.succeeded();
        assert!(backoff.ready(now));
        assert_eq!(backoff.failed(now, CHECK), CHECK);
    }

    #[test]
    fn a_stale_failure_does_not_overwrite_a_newer_success() {
        let mut backoff = Backoff::default();
        let now = Instant::now();
        let started_gen = backoff.ready_at(now);
        assert!(started_gen.is_some());
        // Another caller's snapshot succeeded and reset waits before our failed attempt returned.
        backoff.succeeded();
        assert_eq!(
            backoff.failed_if(started_gen.unwrap_or(u64::MAX), now, CHECK),
            None
        );
        assert!(backoff.ready(now));
    }

    #[test]
    fn a_snapshot_taken_sooner_waits_for_news_and_a_rest() {
        let end = Instant::now();
        let last = |took| Last {
            log: (3, 40),
            end,
            took,
        };
        let after = |seconds| end + Duration::from_secs(seconds);
        let quick = last(Duration::from_millis(5));
        assert!(!quick.over((3, 41), after(9), false));
        assert!(quick.over((3, 41), after(11), false));
        assert!(
            !quick.over((3, 40), after(11), false),
            "nothing was logged since"
        );
        assert!(quick.over((4, 0), after(11), false));
        let long = last(Duration::from_secs(60));
        assert!(!long.over((4, 0), after(230), false));
        assert!(long.over((4, 0), after(250), false));
        // While the shards wait for it they do nothing else.
        assert!(quick.over((3, 41), after(1), true));
        assert!(!quick.over((3, 40), after(1), true));
        assert!(!long.over((4, 0), after(50), true));
        assert!(long.over((4, 0), after(61), true));
    }

    #[test]
    fn shards_wait_for_a_snapshot_only_while_one_can_be_taken()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory =
            std::env::temp_dir().join(format!("wf-snapshot-waits-{}", std::process::id()));
        let config = QueueNodeConfig {
            shards: 1,
            schedule_poll: None,
            ..QueueNodeConfig::default()
        };
        let node = QueueNode::open(&directory, config)?;
        let router = node.router.as_ref().ok_or("no router")?;
        let snapshots = node.snapshots.as_ref().ok_or("no snapshots")?;
        let log = router.pressure.log();
        log.limit(0, Some(0));
        assert!(log.spent(), "the node takes snapshots");
        // One that has nowhere to go fails.
        let place = directory.join("snapshots");
        let aside = directory.join("aside");
        std::fs::rename(&place, &aside)?;
        router.pressure.want_snapshot(true);
        let until = Instant::now() + Duration::from_secs(20);
        while log.spent() {
            assert!(Instant::now() < until, "they wait for one that fails");
            std::thread::sleep(CHECK / 10);
        }
        std::fs::rename(&aside, &place)?;
        snapshots.take(router)?;
        assert!(log.spent());
        drop(node);
        std::fs::remove_dir_all(directory)?;
        Ok(())
    }

    #[test]
    fn a_node_that_wants_one_takes_a_snapshot_before_its_log_is_long()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory =
            std::env::temp_dir().join(format!("wf-snapshot-sooner-{}", std::process::id()));
        let config = QueueNodeConfig {
            shards: 1,
            schedule_poll: None,
            ..QueueNodeConfig::default()
        };
        let node = QueueNode::open(&directory, config)?;
        let taken = || -> std::io::Result<usize> {
            let entries = std::fs::read_dir(directory.join("snapshots"))?.flatten();
            let ending = |path: std::path::PathBuf| path.extension().map(std::ffi::OsStr::to_owned);
            Ok(entries
                .filter(|entry| ending(entry.path()).is_some_and(|ending| ending == "snapshot"))
                .count())
        };
        std::thread::sleep(2 * CHECK);
        assert_eq!(taken()?, 0);
        let router = node.router.as_ref().ok_or("no router")?;
        router.pressure.want_snapshot(true);
        let until = Instant::now() + Duration::from_secs(20);
        while taken()? == 0 {
            assert!(Instant::now() < until, "no snapshot was taken");
            std::thread::sleep(CHECK / 10);
        }
        drop(node);
        std::fs::remove_dir_all(directory)?;
        Ok(())
    }
}
