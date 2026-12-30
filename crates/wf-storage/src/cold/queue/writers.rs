//! The cold writer thread's files: one per removal hour, and the ones closed
//! during the current round, which its sync still covers. Only the hours used
//! last keep their file open: Flows kept for a week leave in 168 hours, and
//! for a year in 8,760, more than a process may have open.

use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::sync::Arc;

use super::super::{ColdStore, ColdWriter};

/// Most removal hours whose file stays open. A round's sync opens the others'
/// one at a time.
pub(super) const KEPT_OPEN: usize = 16;

/// Writers by removal hour, plus writers closed this round.
pub(super) struct Writers {
    open: BTreeMap<u64, ColdWriter>,
    /// The hours used last, the latest at the back; no other has its file
    /// open between rounds.
    recent: VecDeque<u64>,
    /// Full or broken writers closed this round. Images the round placed in
    /// them are answered only once the round's sync wrote them, so they are
    /// sealed after it.
    closing: Vec<ColdWriter>,
    max_file_bytes: u64,
}

impl Writers {
    pub(super) const fn new(max_file_bytes: u64) -> Self {
        Self {
            open: BTreeMap::new(),
            recent: VecDeque::new(),
            closing: Vec::new(),
            max_file_bytes,
        }
    }

    /// Most bytes a file takes before the next starts.
    pub(super) const fn max_file_bytes(&self) -> u64 {
        self.max_file_bytes
    }

    /// The open writer for `hour`, if any.
    pub(super) fn get_mut(&mut self, hour: u64) -> Option<&mut ColdWriter> {
        self.open.get_mut(&hour)
    }

    /// The writer for `hour`; a full or broken one is closed first and a new
    /// file started.
    ///
    /// # Errors
    /// A new file cannot be created.
    pub(super) fn for_hour(
        &mut self,
        store: &Arc<ColdStore>,
        hour: u64,
    ) -> io::Result<&mut ColdWriter> {
        let max_file_bytes = self.max_file_bytes;
        if self
            .open
            .get(&hour)
            .is_some_and(|writer| writer.is_broken() || writer.length() >= max_file_bytes)
            && let Some(mut closed) = self.open.remove(&hour)
        {
            // Should this fail, the round's sync tells of it.
            closed.let_go();
            self.closing.push(closed);
        }
        self.used(hour);
        match self.open.entry(hour) {
            std::collections::btree_map::Entry::Occupied(entry) => Ok(entry.into_mut()),
            std::collections::btree_map::Entry::Vacant(entry) => Ok(entry.insert(store.writer()?)),
        }
    }

    /// Marks `hour` as the latest used; the one unused the longest lets its
    /// file go when there are too many.
    fn used(&mut self, hour: u64) {
        if self.recent.back() == Some(&hour) {
            return;
        }
        if let Some(at) = self.recent.iter().position(|recent| *recent == hour) {
            self.recent.remove(at);
        } else if self.recent.len() >= KEPT_OPEN
            && let Some(oldest) = self.recent.pop_front()
            && let Some(writer) = self.open.get_mut(&oldest)
        {
            writer.let_go();
        }
        self.recent.push_back(hour);
    }

    /// Syncs every writer, open and closed this round, and returns the kind
    /// of the first failure.
    pub(super) fn sync(&mut self) -> Result<(), io::ErrorKind> {
        let mut synced = Ok(());
        let recent = &self.recent;
        let open = self.open.iter_mut();
        let closing = self.closing.iter_mut().map(|writer| (false, writer));
        for (kept, writer) in
            closing.chain(open.map(|(hour, writer)| (recent.contains(hour), writer)))
        {
            if let Err(error) = writer.sync()
                && synced.is_ok()
            {
                synced = Err(error.kind());
            }
            if !kept {
                writer.let_go();
            }
        }
        synced
    }

    /// After a round's answers: seals the writers closed during it and the
    /// open ones that broke.
    pub(super) fn seal_closed(&mut self) {
        let broken: Vec<u64> = self
            .open
            .iter()
            .filter(|(_, writer)| writer.is_broken())
            .map(|(hour, _)| *hour)
            .collect();
        for hour in broken {
            if let Some(writer) = self.open.remove(&hour) {
                self.closing.push(writer);
            }
        }
        for writer in self.closing.drain(..) {
            drop(writer.seal());
        }
        // One without a writer, also since none could be made, has no file open.
        self.recent.retain(|hour| self.open.contains_key(hour));
    }

    /// How many hours have a writer.
    pub(super) fn open_count(&self) -> usize {
        self.open.len()
    }

    /// How many files the writers have open.
    #[cfg(test)]
    pub(super) fn open_files(&self) -> usize {
        let writers = self.open.values().chain(&self.closing);
        writers.filter(|writer| writer.is_open()).count()
    }

    /// The earliest removal hour with an open writer.
    pub(super) fn first_hour(&self) -> Option<u64> {
        self.open.first_key_value().map(|(hour, _)| *hour)
    }

    /// Seals the open writers of removal hours before `current`.
    pub(super) fn seal_before(&mut self, current: u64) {
        let past: Vec<u64> = self.open.range(..current).map(|(hour, _)| *hour).collect();
        for hour in past {
            if let Some(writer) = self.open.remove(&hour) {
                drop(writer.seal());
            }
        }
        self.recent.retain(|hour| *hour >= current);
    }

    /// Seals every writer, when the thread stops.
    pub(super) fn seal_all(&mut self) {
        let open = std::mem::take(&mut self.open);
        for writer in self.closing.drain(..).chain(open.into_values()) {
            drop(writer.seal());
        }
    }
}
