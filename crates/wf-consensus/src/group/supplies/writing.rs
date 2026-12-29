//! The snapshots a member writes now (ADR-060): its own, and those of other
//! members that come in. Each may fit its disk and the two of them not, and a
//! snapshot that finds no room stops its member (ADR-046), so each takes its
//! turn before its first byte.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use wf_ports::consensus::reserves::Reserves;

/// What is being written.
#[derive(Debug, Default)]
struct Written {
    own: bool,
    /// The bytes of those that come in.
    others: u64,
}

/// The snapshots being written; clones share them.
#[derive(Clone, Debug, Default)]
pub(super) struct Writing(Arc<Mutex<Written>>);

/// The room one snapshot takes while it is written, given back once dropped.
#[derive(Debug)]
pub(in super::super) struct Turn {
    writing: Writing,
    /// The bytes of one that comes in; none for the member's own.
    others: Option<u64>,
}

impl Drop for Turn {
    fn drop(&mut self) {
        let mut written = self.writing.lock();
        match self.others {
            Some(bytes) => written.others = written.others.saturating_sub(bytes),
            None => written.own = false,
        }
    }
}

impl Writing {
    fn lock(&self) -> MutexGuard<'_, Written> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether the member may write one of its own to the disk `node` looks
    /// after: not while another comes in, which holds more than its own would
    /// and lets go of as much of its log.
    fn may(written: &Written, node: &dyn Reserves) -> bool {
        !written.own && written.others == 0 && node.fits(0, true)
    }

    /// Whether it may now.
    pub(super) fn may_own(&self, node: &dyn Reserves) -> bool {
        Self::may(&self.lock(), node)
    }

    /// Takes its turn, if it may.
    pub(super) fn own(&self, node: &dyn Reserves) -> Option<Turn> {
        let mut written = self.lock();
        if !Self::may(&written, node) {
            return None;
        }
        written.own = true;
        Some(Turn {
            writing: self.clone(),
            others: None,
        })
    }

    /// Takes the turn of one of `bytes` that comes in, if there is room for it
    /// beside what is being written.
    pub(super) fn another(&self, node: &dyn Reserves, bytes: u64) -> Option<Turn> {
        let mut written = self.lock();
        let others = written.others.saturating_add(bytes);
        node.fits(others, written.own).then(|| {
            written.others = others;
            Turn {
                writing: self.clone(),
                others: Some(bytes),
            }
        })
    }
}
