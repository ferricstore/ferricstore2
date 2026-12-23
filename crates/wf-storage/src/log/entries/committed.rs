//! The committed entries among an entry log's records, for a reader that has
//! the records and no log (ADR-052): a backup, whose copy of a member's log
//! holds what the member took, entries that lost to another leader's included.
//!
//! The records are read twice in the same order. [`Committed`] notes which
//! record holds each entry, as opening the log would, but for purges: a purge
//! names what a later snapshot holds, not the one the reader has.
//! [`Places`] then picks those records out.

use super::codec::{self, Record};

/// Which records hold the entries after one and up to another.
pub(crate) struct Committed {
    after: u64,
    upto: u64,
    /// The record that holds each entry after `after`, by its number.
    places: Vec<u64>,
    /// Records read.
    read: u64,
}

impl Committed {
    /// Nothing noted yet of the entries after `after` and up to `upto`.
    pub(crate) const fn between(after: u64, upto: u64) -> Self {
        Self {
            after,
            upto,
            places: Vec::new(),
            read: 0,
        }
    }

    /// How many entries after `after` there are up to `index`.
    fn count(&self, index: u64) -> usize {
        usize::try_from(index.saturating_sub(self.after)).unwrap_or(usize::MAX)
    }

    /// Notes the next record; `false` when no entry log wrote it.
    pub(crate) fn note(&mut self, record: &[u8]) -> bool {
        let number = self.read;
        self.read = number.saturating_add(1);
        if let Some(id) = codec::entry_id_of(record) {
            // An entry replaces those from its index on.
            self.places.truncate(self.count(id.index.saturating_sub(1)));
            let next = self
                .after
                .saturating_add(u64::try_from(self.places.len()).unwrap_or(u64::MAX))
                .saturating_add(1);
            if id.index == next && id.index <= self.upto {
                self.places.push(number);
            }
            return true;
        }
        match codec::decode(record) {
            Some(Record::Truncate(after)) => {
                self.places.truncate(self.count(after.unwrap_or(0)));
                true
            }
            Some(Record::Vote(_) | Record::Purge(_) | Record::Voter) => true,
            Some(Record::Entry(..)) | None => false,
        }
    }

    /// Where the entries are, or the first one that is not there.
    pub(crate) fn places(self) -> Result<Places, u64> {
        let held = u64::try_from(self.places.len()).unwrap_or(u64::MAX);
        let last = self.after.saturating_add(held);
        if last < self.upto {
            return Err(last.saturating_add(1));
        }
        Ok(Places {
            left: self.places.into_iter().peekable(),
            read: 0,
        })
    }
}

/// Picks the noted entries out of the records, read again from the first.
pub(crate) struct Places {
    left: std::iter::Peekable<std::vec::IntoIter<u64>>,
    read: u64,
}

impl Places {
    /// The next record's entry, when it is one of those noted.
    pub(crate) fn take<'a>(&mut self, record: &'a [u8]) -> Option<&'a [u8]> {
        let number = self.read;
        self.read = number.saturating_add(1);
        self.left.next_if_eq(&number)?;
        codec::entry_bytes(record)
    }
}

#[cfg(test)]
mod tests {
    use super::super::EntryId;
    use super::super::codec::{entry, purge, truncate, vote, voter};
    use super::Committed;

    fn id(term: u64, index: u64) -> EntryId {
        EntryId {
            term,
            node: 1,
            index,
        }
    }

    /// The entries after `after` and up to `upto` in `records`, or the first
    /// that is missing.
    fn between(records: &[Vec<u8>], after: u64, upto: u64) -> Result<Vec<&[u8]>, u64> {
        let mut committed = Committed::between(after, upto);
        assert!(records.iter().all(|record| committed.note(record)));
        let mut places = committed.places()?;
        Ok(records
            .iter()
            .filter_map(|record| places.take(record))
            .collect())
    }

    #[test]
    fn an_entry_replaces_those_from_its_index_on_and_a_purge_none() {
        let records = [
            voter(),
            entry(id(1, 1), b"a"),
            entry(id(1, 2), b"b"),
            entry(id(1, 3), b"lost"),
            entry(id(1, 4), b"lost"),
            vote(b"v"),
            // A new leader's entry without a truncation before it.
            entry(id(2, 3), b"c"),
            purge(id(1, 2)),
            entry(id(2, 4), b"lost"),
            truncate(Some(3)),
            entry(id(3, 4), b"d"),
            entry(id(3, 5), b"not applied yet"),
        ];
        let all: [&[u8]; 4] = [b"a", b"b", b"c", b"d"];
        assert_eq!(between(&records, 0, 4).as_deref(), Ok(&all[..]));
        assert_eq!(between(&records, 1, 4).as_deref(), Ok(&all[1..]));
        assert_eq!(between(&records, 2, 3).as_deref(), Ok(&all[2..3]));
        assert_eq!(between(&records, 4, 4).as_deref(), Ok(&[][..]));
        assert_eq!(between(&records, 0, 6), Err(6));
        assert_eq!(between(&records, 5, 7), Err(6));
    }

    #[test]
    fn a_log_that_skipped_entries_holds_none_before_the_gap() {
        let records = [
            entry(id(1, 1), b"a"),
            purge(id(3, 7)),
            entry(id(3, 8), b"h"),
            entry(id(3, 9), b"i"),
        ];
        assert_eq!(between(&records, 0, 9), Err(2));
        let after: [&[u8]; 2] = [b"h", b"i"];
        assert_eq!(between(&records, 7, 9).as_deref(), Ok(&after[..]));
        // Dropping everything, and an entry the snapshot holds.
        let records = [
            entry(id(1, 6), b"f"),
            entry(id(1, 7), b"g"),
            truncate(None),
            entry(id(2, 5), b"e"),
            entry(id(2, 6), b"F"),
        ];
        let after: [&[u8]; 1] = [b"F"];
        assert_eq!(between(&records, 5, 6).as_deref(), Ok(&after[..]));
    }

    #[test]
    fn bytes_no_log_wrote_are_refused() {
        assert!(!Committed::between(0, 1).note(b"Z"));
        assert!(!Committed::between(0, 1).note(b"E"));
    }
}
