//! The snapshot directory is synced before the newest snapshot is read: an
//! open deletes what the one before needs once it trusts the newest.

#[cfg(test)]
mod suite {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::super::{SnapshotError, SnapshotFiles, fault};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    static NEXT: AtomicU64 = AtomicU64::new(0);

    /// A directory that goes with its owner.
    struct Dir(PathBuf);

    impl Dir {
        fn new() -> TestResult<Self> {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos();
            let path = std::env::temp_dir().join(format!(
                "wf-snapshot-sync-{}-{nanos}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::SeqCst)
            ));
            std::fs::create_dir(&path)?;
            Ok(Self(path))
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            drop(std::fs::remove_dir_all(&self.0));
        }
    }

    #[test]
    fn the_newest_snapshot_is_not_read_while_its_directory_cannot_be_synced() -> TestResult {
        let root = Dir::new()?;
        let files = SnapshotFiles::open(&root.0)?;
        files.write(1, &[b"older"])?;
        files.write(2, &[b"newest"])?;
        fault::arm(&root.0);
        assert_eq!(files.newest(), Err(SnapshotError::Unavailable));
        // The failure was once: the next read is whole.
        assert_eq!(files.newest()?, Some((2, b"newest".to_vec())));
        Ok(())
    }

    /// An empty listing is trusted too: with no snapshot the open deletes
    /// every stub file, so the directory is synced before it is listed.
    #[test]
    fn an_empty_snapshots_directory_that_cannot_be_synced_does_not_open() -> TestResult {
        let root = Dir::new()?;
        let files = SnapshotFiles::open(&root.0)?;
        fault::arm(&root.0);
        assert_eq!(files.newest(), Err(SnapshotError::Unavailable));
        assert_eq!(files.newest()?, None);
        Ok(())
    }

    /// A snapshot renamed into place whose sync failed is read once a later
    /// sync holds, and not before.
    #[test]
    fn an_unsynced_snapshot_is_read_once_its_directory_is_synced() -> TestResult {
        let root = Dir::new()?;
        let files = SnapshotFiles::open(&root.0)?;
        fault::arm(&root.0);
        assert_eq!(files.write(1, &[b"body"]), Err(SnapshotError::Unsynced));
        fault::arm(&root.0);
        assert_eq!(files.newest(), Err(SnapshotError::Unavailable));
        assert_eq!(files.newest()?, Some((1, b"body".to_vec())));
        Ok(())
    }
}
