//! What one request does under the lock when as much is kept as may be.

use std::time::{Duration, Instant};

use super::*;

/// Far more than it takes, and far less than a search through all workers or
/// all partitions for each request does.
const QUICK: Duration = Duration::from_secs(2);

/// That `work` can be quick: a machine that is busy with something else
/// makes it slow once, not each time.
fn is_quick(mut work: impl FnMut() -> TestResult<Duration>) -> TestResult {
    let mut took = Vec::new();
    for _ in 0..5 {
        took.push(work()?);
        if took.last() < Some(&QUICK) {
            return Ok(());
        }
    }
    Err(format!("it took {took:?}").into())
}

/// Workers whose times are up one after another, a millisecond apart: each
/// request takes out one and leaves the others alone.
#[test]
fn the_end_of_one_worker_costs_nothing_for_the_others() -> TestResult {
    let one = names(&["a"]);
    is_quick(|| {
        let mut listed = settled();
        let mut when = LATER;
        for index in 0..MAX_WORKERS {
            let ttl_ms = 1_000 + u64::try_from(index)?;
            listed.beat(&beat(&format!("w{index}"), ttl_ms, &one), at(LATER))?;
        }
        let started = Instant::now();
        for left in (0..MAX_WORKERS).rev() {
            let (told, _) = listed.list(&list(1), at(when + 1_000));
            assert_eq!(told.workers, left);
            when += 1;
        }
        let took = started.elapsed();
        assert_eq!(listed.kept(), (0, 0));
        Ok(took)
    })
}

/// A list of one worker does not look through what all of them named.
#[test]
fn a_short_list_costs_nothing_for_what_it_leaves_out() -> TestResult {
    // Each try has a list of its own, so that none is quick for what the one
    // before did.
    is_quick(|| {
        let mut listed = settled();
        for worker in 0..256 {
            let own: Vec<_> = (0..1_024)
                .map(|index| format!("p{worker}-{index}").into_bytes())
                .collect();
            listed.beat(&beat(&format!("w{worker:03}"), 60_000, &own), at(LATER))?;
        }
        assert_eq!(listed.kept(), (256, MAX_NAMED));
        let started = Instant::now();
        for _ in 0..1_000 {
            let (_, first) = listed.list(&list(1), at(LATER));
            let [first] = first.as_slice() else {
                return Err(format!("{first:?}").into());
            };
            assert_eq!(first.assigned, 1_024);
        }
        Ok(started.elapsed())
    })
}
