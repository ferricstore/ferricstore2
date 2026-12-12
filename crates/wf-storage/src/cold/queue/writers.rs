//! The cold writer thread's files: one open per removal hour, and the ones
//! closed during the current round, which its sync still covers.

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;

use super::super::{ColdStore, ColdWriter};

/// Open writers by removal hour, plus writers closed this round.
pub(super) struct Writers {
    open: BTreeMap<u64, ColdWriter>,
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
            && let Some(closed) = self.open.remove(&hour)
        {
            self.closing.push(closed);
        }
        match self.open.entry(hour) {
            std::collections::btree_map::Entry::Occupied(entry) => Ok(entry.into_mut()),
            std::collections::btree_map::Entry::Vacant(entry) => Ok(entry.insert(store.writer()?)),
        }
    }

    /// Syncs every writer, open and closed this round, and returns the kind
    /// of the first failure.
    pub(super) fn sync(&mut self) -> Result<(), io::ErrorKind> {
        let mut synced = Ok(());
        for writer in self.closing.iter_mut().chain(self.open.values_mut()) {
            if let Err(error) = writer.sync()
                && synced.is_ok()
            {
                synced = Err(error.kind());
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
    }

    /// How many writers are open.
    pub(super) fn open_count(&self) -> usize {
        self.open.len()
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
    }

    /// Seals every writer, when the thread stops.
    pub(super) fn seal_all(&mut self) {
        let open = std::mem::take(&mut self.open);
        for writer in self.closing.drain(..).chain(open.into_values()) {
            drop(writer.seal());
        }
    }
}
