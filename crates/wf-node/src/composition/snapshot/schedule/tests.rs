//! The waits between failed snapshots: each failure in a row doubles them up
//! to the longest, and a snapshot taken starts them again.

#[cfg(test)]
mod suite {
    use std::time::{Duration, Instant};

    use super::super::{Backoff, LONGEST_WAIT};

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
}
