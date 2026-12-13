//! The entry log as the consensus log port: each call is the entry log's
//! own, its refusals as the port's error.

use std::fmt;
use std::ops::Range;

use wf_ports::consensus::log::{ConsensusLog, ConsensusLogError, EntryBytes, ReadFailed};

use super::notifier::Completion;
use super::{EntryId, EntryLog};

fn port_error(error: impl fmt::Display) -> ConsensusLogError {
    ConsensusLogError::new(error.to_string())
}

impl ConsensusLog for EntryLog {
    fn bounds(&self) -> (Option<EntryId>, Option<EntryId>) {
        Self::bounds(self)
    }

    fn vote(&self) -> Option<Vec<u8>> {
        Self::vote(self)
    }

    fn save_vote(&self, vote: &[u8]) -> Result<(), ConsensusLogError> {
        Self::save_vote(self, vote).map_err(port_error)
    }

    fn voter(&self) -> bool {
        Self::voter(self)
    }

    fn save_voter(&self) -> Result<(), ConsensusLogError> {
        Self::save_voter(self).map_err(port_error)
    }

    fn append(
        &self,
        entries: Vec<(EntryId, EntryBytes)>,
        done: wf_ports::consensus::log::Durable,
    ) -> Result<(), ConsensusLogError> {
        self.append_with(entries, Completion::Port(done))
            .map_err(port_error)
    }

    fn entries(&self, range: Range<u64>) -> Result<Vec<(EntryId, EntryBytes)>, ReadFailed> {
        Self::entries(self, range)
    }

    fn entries_budgeted(
        &self,
        range: Range<u64>,
        max_bytes: usize,
    ) -> Result<Vec<(EntryId, EntryBytes)>, ReadFailed> {
        Self::entries_budgeted(self, range, max_bytes)
    }

    fn entries_substituting(
        &self,
        range: Range<u64>,
        node: u64,
        stub: &EntryBytes,
    ) -> Result<Vec<(EntryId, EntryBytes)>, ReadFailed> {
        Self::entries_substituting(self, range, node, stub)
    }

    fn truncate_after(&self, after: Option<u64>) -> Result<(), ConsensusLogError> {
        Self::truncate_after(self, after).map_err(port_error)
    }

    fn purge(&self, upto: EntryId) -> Result<(), ConsensusLogError> {
        Self::purge(self, upto).map_err(port_error)
    }

    fn close(&self) {
        Self::close(self);
    }
}
