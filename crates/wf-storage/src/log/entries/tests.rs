//! The entries kept in memory (ADR-018): an append or a truncation costs
//! what it adds or drops, not every entry kept since the last purge, and
//! the kept entries stay one run of indexes.

use std::sync::Arc;
use std::time::{Duration, Instant};

use super::EntryId;
use super::kept::{Disk, State};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn id(term: u64, index: u64) -> EntryId {
    EntryId {
        term,
        node: 1,
        index,
    }
}

fn indexes(state: &State) -> Vec<(u64, u64)> {
    state
        .entries
        .iter()
        .map(|kept| (kept.id.term, kept.id.index))
        .collect()
}

#[test]
fn an_append_does_not_scan_the_entries_kept() -> TestResult {
    let mut state = State::new(usize::MAX, None);
    let bytes: Arc<[u8]> = Arc::from(&b"entry"[..]);
    let started = Instant::now();
    for index in 1..=100_000 {
        state.push(id(1, index), Arc::clone(&bytes), (0, Disk::Batch(0, 0)))?;
    }
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(500),
        "100k appends took {elapsed:?}"
    );
    Ok(())
}

#[test]
fn truncations_and_purges_keep_one_run_of_indexes() -> TestResult {
    let mut state = State::new(usize::MAX, None);
    let bytes: Arc<[u8]> = Arc::from(&b"entry"[..]);
    for index in 1..=10 {
        state.push(id(1, index), Arc::clone(&bytes), (0, Disk::Batch(0, 0)))?;
    }
    // A new leader's entry replaces the suffix from its index on.
    state.push(id(2, 7), Arc::clone(&bytes), (0, Disk::Batch(0, 0)))?;
    assert_eq!(indexes(&state).last(), Some(&(2, 7)));
    assert_eq!(indexes(&state).len(), 7);
    state.truncate(Some(4));
    assert_eq!(
        indexes(&state),
        (1..=4).map(|index| (1, index)).collect::<Vec<_>>()
    );
    state.truncate(Some(9));
    assert_eq!(indexes(&state).len(), 4, "nothing after the last");
    state.truncate(Some(u64::MAX));
    assert_eq!(indexes(&state).len(), 4, "nothing after the last");
    state.purge(id(1, 2));
    assert_eq!(indexes(&state), vec![(1, 3), (1, 4)]);
    state.truncate(Some(1));
    assert_eq!(indexes(&state), vec![], "everything after a purged index");
    assert_eq!(state.last(), Some(id(1, 2)));
    state.push(id(3, 3), Arc::clone(&bytes), (0, Disk::Batch(0, 0)))?;
    assert_eq!(indexes(&state), vec![(3, 3)]);
    state.truncate(None);
    assert_eq!(indexes(&state), vec![]);
    Ok(())
}
