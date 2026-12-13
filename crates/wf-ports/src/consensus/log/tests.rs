//! The default reads of the consensus log port: a budget that ends a read
//! before the entry that failed makes no failure of it; any other failure
//! stays one, with the entries before it.

use std::ops::Range;

use super::{ConsensusLog, ConsensusLogError, Durable, Entry, EntryBytes, EntryId, ReadFailed};

/// A log whose reads answer what it was given.
struct Answering(Result<Vec<Entry>, ReadFailed>);

impl ConsensusLog for Answering {
    fn bounds(&self) -> (Option<EntryId>, Option<EntryId>) {
        (None, None)
    }

    fn vote(&self) -> Option<Vec<u8>> {
        None
    }

    fn save_vote(&self, _vote: &[u8]) -> Result<(), ConsensusLogError> {
        Ok(())
    }

    fn voter(&self) -> bool {
        false
    }

    fn save_voter(&self) -> Result<(), ConsensusLogError> {
        Ok(())
    }

    fn append(&self, _entries: Vec<Entry>, _done: Durable) -> Result<(), ConsensusLogError> {
        Ok(())
    }

    fn entries(&self, _range: Range<u64>) -> Result<Vec<Entry>, ReadFailed> {
        self.0.clone()
    }

    fn truncate_after(&self, _after: Option<u64>) -> Result<(), ConsensusLogError> {
        Ok(())
    }

    fn purge(&self, _upto: EntryId) -> Result<(), ConsensusLogError> {
        Ok(())
    }

    fn close(&self) {}
}

/// Entries `indexes`, 100 bytes each.
fn entries(indexes: Range<u64>) -> Vec<Entry> {
    indexes
        .map(|index| {
            let id = EntryId {
                term: 1,
                node: 1,
                index,
            };
            (id, EntryBytes::from_vec(vec![0; 100]))
        })
        .collect()
}

fn failed_after(indexes: Range<u64>) -> Answering {
    Answering(Err(ReadFailed {
        prefix: entries(indexes),
        error: ConsensusLogError::new("entry 4 cannot be read".to_string()),
    }))
}

/// What a read answered: its entries' indexes, and whether it failed.
fn answer(read: Result<Vec<Entry>, ReadFailed>) -> (Vec<u64>, bool) {
    let indexes = |entries: Vec<Entry>| entries.into_iter().map(|(id, _)| id.index).collect();
    match read {
        Ok(entries) => (indexes(entries), false),
        Err(failed) => (indexes(failed.prefix), true),
    }
}

#[test]
fn a_budgeted_read_of_an_intact_log_stops_at_the_budget_taking_one_entry_at_least() {
    let log = Answering(Ok(entries(1..6)));
    assert_eq!(
        answer(log.entries_budgeted(1..9, 250)),
        (vec![1, 2, 3], false)
    );
    assert_eq!(answer(log.entries_budgeted(1..9, 1)), (vec![1], false));
    assert_eq!(
        answer(log.entries_budgeted(1..9, usize::MAX)),
        (vec![1, 2, 3, 4, 5], false)
    );
}

#[test]
fn a_budgeted_read_fails_only_when_the_entry_that_failed_is_within_its_budget() {
    let log = failed_after(1..4);
    // Entries 1 to 3 are 300 bytes: a budget of 250 ends the read before
    // entry 4, which is never taken; one of 350 takes it, and it fails.
    assert_eq!(
        answer(log.entries_budgeted(1..9, 250)),
        (vec![1, 2, 3], false)
    );
    assert_eq!(
        answer(log.entries_budgeted(1..9, 350)),
        (vec![1, 2, 3], true)
    );
    // A budget that ends the read inside the entries read.
    assert_eq!(answer(log.entries_budgeted(1..9, 150)), (vec![1, 2], false));
    // The first entry failing is a failure with none read, whatever the
    // budget: at least one entry is taken.
    let first = failed_after(1..1);
    assert_eq!(answer(first.entries_budgeted(1..9, 1)), (Vec::new(), true));
}

#[test]
fn a_substituting_read_defaults_to_the_log_s_own_read() {
    let stub = EntryBytes::from_slice(b"stub");
    assert_eq!(
        answer(failed_after(1..3).entries_substituting(1..9, 1, &stub)),
        (vec![1, 2], true)
    );
}
