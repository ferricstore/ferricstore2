//! What a file written in the background may have that is not on the disk yet
//! (ADR-056). The system keeps it in memory, counts it against the process's
//! control group and cannot take it back: a snapshot written whole and only
//! then synced took what the node kept free, and the system ended the node.

/// How much a writer may leave unsynced, and how much it has.
///
/// ```
/// use wf_storage::snapshot::files::SnapshotFiles;
/// use wf_storage::unsynced::Unsynced;
///
/// let directory = std::env::temp_dir().join(format!("unsynced-{}", std::process::id()));
/// // Its files are synced after every 4 MiB written.
/// let files = SnapshotFiles::open(&directory)?.with_unsynced(Unsynced::at_most(4 << 20));
/// assert_eq!(files.ids()?, []);
/// # std::fs::remove_dir_all(directory).ok();
/// # Ok::<(), wf_storage::snapshot::files::SnapshotError>(())
/// ```
#[derive(Clone, Copy, Debug)]
pub struct Unsynced {
    most: u64,
    bytes: u64,
}

impl Default for Unsynced {
    /// As much as the system keeps.
    fn default() -> Self {
        Self::at_most(u64::MAX)
    }
}

impl Unsynced {
    /// About `most` bytes: what is written at once is not split.
    #[must_use]
    pub const fn at_most(most: u64) -> Self {
        Self { most, bytes: 0 }
    }

    /// The same, or about `most` bytes where that is more.
    pub(crate) fn or_at_most(self, most: usize) -> Self {
        let most = u64::try_from(most).unwrap_or(u64::MAX);
        Self {
            most: self.most.max(most),
            ..self
        }
    }

    /// Counts `bytes` more; whether the writer is to sync now what it wrote,
    /// after which it counts anew.
    pub(crate) fn due(&mut self, bytes: usize) -> bool {
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        self.bytes = self.bytes.saturating_add(bytes);
        if self.bytes < self.most {
            return false;
        }
        #[cfg(test)]
        tests::synced(self.bytes);
        self.bytes = 0;
        true
    }
}

#[cfg(test)]
pub(crate) mod tests;
