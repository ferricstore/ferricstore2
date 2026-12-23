//! What a backup holds back of a node's tidying (ADR-049): the log it has not
//! copied yet, and a snapshot's files while it copies them.

use std::sync::atomic::{AtomicU64, Ordering};

use wf_storage::backup::{BackupError, Links};
use wf_storage::snapshot::files::stubs::StubFiles;

use crate::composition::NodeError;
use crate::composition::router::Router;

use super::{Snapshots, Taken};

/// Segments kept for a backup that does not take them, before a node goes on
/// without it: 4 GiB of log at the default size.
const LONGEST: u64 = 32;
/// No log is needed.
const NONE: u64 = u64::MAX;

/// The first segment a backup still needs.
pub(crate) struct Keep(AtomicU64);

impl Keep {
    /// Everything from `segment` on, until the backup says what it needs.
    pub(crate) fn from(segment: u64) -> Self {
        Self(AtomicU64::new(segment))
    }

    /// The backup needs the log from `segment` on.
    pub(crate) fn needs(&self, segment: u64) {
        self.0.store(segment, Ordering::Release);
    }

    /// The backup needs no log until it starts anew.
    pub(crate) fn nothing(&self) {
        self.needs(NONE);
    }

    /// A base starts at `segment`: a backup that needed none needs it on.
    pub(crate) fn starts(&self, segment: u64) {
        let _needed = self
            .0
            .compare_exchange(NONE, segment, Ordering::AcqRel, Ordering::Acquire);
    }

    /// The segment the log may be removed before, of a node that needs none
    /// before `base` itself.
    pub(crate) fn removable(&self, base: u64) -> u64 {
        let needed = self.0.load(Ordering::Acquire);
        if base.saturating_sub(needed) <= LONGEST {
            return base.min(needed);
        }
        let dropped = self
            .0
            .compare_exchange(needed, NONE, Ordering::AcqRel, Ordering::Acquire);
        if dropped.is_ok() {
            tracing::warn!(
                "the backup is more than {LONGEST} log segments behind: the log before segment \
                 {base} goes without it, and the next base starts anew"
            );
        }
        base
    }
}

impl Snapshots {
    /// Removes the log before `base` that no backup needs.
    pub(super) fn trim(&self, base: u64) -> Result<(), NodeError> {
        let before = self.keep.as_ref().map_or(base, |keep| keep.removable(base));
        Ok(self.log.remove_before(before)?)
    }

    /// Holds the files snapshot `id` needs: its own, the stub files it
    /// `named`, and every cold file there is, as none it names has gone yet.
    pub(super) fn hold(
        &self,
        links: &mut Links,
        id: u64,
        named: &[(u64, u64)],
        stubs: &StubFiles,
    ) -> Result<(), BackupError> {
        links.hold(&self.files.file(id), None)?;
        for (hour, length) in named {
            links.hold(&stubs.file(*hour), Some(*length))?;
        }
        let cold = self
            .cold
            .paths()
            .map_err(|error| BackupError::Io(format!("the cold files: {error}")))?;
        for path in cold {
            links.hold(&path, None)?;
        }
        Ok(())
    }

    /// Takes a snapshot whose files `links` holds.
    pub(crate) fn take_held(&self, router: &Router, links: &mut Links) -> Result<Taken, NodeError> {
        self.taking(router, Some(links))
    }
}

#[cfg(test)]
mod tests {
    use super::{Keep, LONGEST};

    #[test]
    fn starts_after_trim_protects_new_base_when_older_hold_was_dropped() {
        let keep = Keep::from(0);
        let new_base = LONGEST + 5;
        // Trimming drops the stale >32-segment hold to NONE.
        assert_eq!(keep.removable(new_base), new_base);
        // Protecting the new base immediately after trim keeps it across subsequent snapshots.
        keep.starts(new_base);
        assert_eq!(keep.removable(new_base + 1), new_base);
        assert_eq!(keep.removable(new_base + LONGEST), new_base);
    }

    #[test]
    fn starts_keeps_earlier_in_range_hold_intact() {
        let keep = Keep::from(10);
        let new_base = 20;
        assert_eq!(keep.removable(new_base), 10);
        keep.starts(new_base);
        assert_eq!(keep.removable(new_base + 5), 10);
    }
}
