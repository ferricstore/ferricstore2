//! The snapshot directory is synced before the newest snapshot is read: an
//! open deletes what the one before needs once it trusts the newest.

#[cfg(test)]
mod suite {
    use std::os::unix::fs::MetadataExt;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use wf_ports::consensus::log::SnapshotStore;

    use super::super::group::GroupSnapshots;
    use super::super::stubs::StubFiles;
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

    fn write(files: &SnapshotFiles, id: u64, parts: &[&[u8]]) -> Result<(), SnapshotError> {
        let body = parts.concat();
        let length = u64::try_from(body.len()).map_err(|_| SnapshotError::Unavailable)?;
        let mut writing = files.begin(id, length)?;
        writing.add(&body)?;
        writing.finish()
    }

    fn read_newest(files: &SnapshotFiles) -> Result<Option<(u64, Vec<u8>)>, SnapshotError> {
        let Some((id, mut body)) = files.newest()? else {
            return Ok(None);
        };
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut body, &mut bytes)
            .map_err(|_| SnapshotError::Unavailable)?;
        Ok(Some((id, bytes)))
    }

    #[test]
    fn the_newest_snapshot_is_not_read_while_its_directory_cannot_be_synced() -> TestResult {
        let root = Dir::new()?;
        let files = SnapshotFiles::open(&root.0)?;
        write(&files, 1, &[b"older"])?;
        write(&files, 2, &[b"newest"])?;
        fault::arm(&root.0);
        assert_eq!(read_newest(&files), Err(SnapshotError::Unavailable));
        // The failure was once: the next read is whole.
        assert_eq!(read_newest(&files)?, Some((2, b"newest".to_vec())));
        Ok(())
    }

    /// An empty listing is trusted too: with no snapshot the open deletes
    /// every stub file, so the directory is synced before it is listed.
    #[test]
    fn an_empty_snapshots_directory_that_cannot_be_synced_does_not_open() -> TestResult {
        let root = Dir::new()?;
        let files = SnapshotFiles::open(&root.0)?;
        fault::arm(&root.0);
        assert_eq!(read_newest(&files), Err(SnapshotError::Unavailable));
        assert_eq!(read_newest(&files)?, None);
        Ok(())
    }

    /// A snapshot renamed into place whose sync failed is read once a later
    /// sync holds, and not before.
    #[test]
    fn an_unsynced_snapshot_is_read_once_its_directory_is_synced() -> TestResult {
        let root = Dir::new()?;
        let files = SnapshotFiles::open(&root.0)?;
        fault::arm(&root.0);
        assert_eq!(write(&files, 1, &[b"body"]), Err(SnapshotError::Unsynced));
        fault::arm(&root.0);
        assert_eq!(read_newest(&files), Err(SnapshotError::Unavailable));
        assert_eq!(read_newest(&files)?, Some((1, b"body".to_vec())));
        Ok(())
    }

    /// Replicated group snapshots obey the same open rule: `newest()` refuses
    /// to read while the snapshot directory cannot be synced.
    #[test]
    fn group_snapshots_newest_fails_while_its_directory_cannot_be_synced() -> TestResult {
        let root = Dir::new()?;
        let store = GroupSnapshots::open(&root.0)?;
        let mut sink = store.create(1)?;
        std::io::Write::write_all(&mut *sink, b"body")?;
        sink.finish()?;
        store.adopt(1)?;
        fault::arm(&root.0);
        assert!(store.newest().is_err());
        assert_eq!(store.newest()?, Some(1));
        Ok(())
    }

    /// An abandoned attempt removes newly created `.stubs` files that no
    /// written snapshot names, while keeping previously named files intact.
    #[test]
    fn stub_files_abandon_removes_newly_created_files_only() -> TestResult {
        let root = Dir::new()?;
        let mut stubs = StubFiles::open(&root.0)?;
        stubs.append(10, b"committed")?;
        stubs.sync()?;
        let lengths: Vec<(u64, u64)> = stubs.lengths().into_iter().collect();
        stubs.written(&lengths)?;
        // New attempt writes to both an existing named hour and a new hour.
        stubs.append(10, b"extra")?;
        stubs.append(20, b"uncommitted")?;
        assert!(root.0.join(format!("{:020}.stubs", 20)).exists());
        stubs.abandon();
        assert!(
            !root.0.join(format!("{:020}.stubs", 20)).exists(),
            "abandoned newly created stub file must be removed"
        );
        assert!(
            root.0.join(format!("{:020}.stubs", 10)).exists(),
            "previously named stub file must stay"
        );
        Ok(())
    }

    /// If an unreferenced `.stubs` file was left on disk while hard-linked by a
    /// backup base, appending to that hour creates a brand-new inode and leaves
    /// the hard-linked backup bytes untouched.
    #[test]
    fn stub_files_append_unlinks_stale_file_preserving_hard_link() -> TestResult {
        let root = Dir::new()?;
        let backup = Dir::new()?;
        let mut stubs = StubFiles::open(&root.0)?;
        stubs.append(10, b"original-backup-bytes")?;
        stubs.sync()?;
        let lengths: Vec<(u64, u64)> = stubs.lengths().into_iter().collect();
        stubs.written(&lengths)?;

        let stub_path = stubs.file(10);
        let backup_link = backup.0.join("00000000000000000010.stubs");
        std::fs::hard_link(&stub_path, &backup_link)?;
        let original_bytes = std::fs::read(&backup_link)?;
        let original_ino = std::fs::metadata(&backup_link)?.ino();

        // Snapshot drops hour 10; simulate a leftover hard-linked file left behind
        // by a previously failed unlink.
        stubs.written(&[])?;
        std::fs::hard_link(&backup_link, &stub_path)?;

        stubs.append(10, b"fresh-attempt-bytes")?;
        stubs.sync()?;

        assert_eq!(
            std::fs::read(&backup_link)?,
            original_bytes,
            "hard-linked backup bytes must stay intact"
        );
        assert_ne!(
            std::fs::metadata(&stub_path)?.ino(),
            original_ino,
            "fresh stub file must allocate a new inode"
        );
        let new_len = *stubs
            .lengths()
            .get(&10)
            .ok_or("hour 10 missing from lengths")?;
        let mut chunks = Vec::new();
        assert!(stubs.read(10, new_len, |chunk| {
            chunks.push(chunk.to_vec());
            Ok::<_, crate::snapshot::files::SnapshotError>(())
        })?);
        assert_eq!(chunks, [b"fresh-attempt-bytes".to_vec()]);
        Ok(())
    }

    /// A failed deletion in `StubFiles::written` still attempts to delete all
    /// remaining unnamed hours instead of stopping at the first error.
    #[test]
    fn stub_files_written_deletes_remaining_unnamed_hours_after_error() -> TestResult {
        let root = Dir::new()?;
        let mut stubs = StubFiles::open(&root.0)?;
        stubs.append(10, b"ten")?;
        stubs.append(20, b"twenty")?;
        stubs.append(30, b"thirty")?;
        stubs.sync()?;

        // Replace hour 20 with a directory so `fs::remove_file` fails with a
        // non-NotFound error, while hours 10 and 30 remain removable files.
        std::fs::remove_file(stubs.file(20))?;
        std::fs::create_dir(stubs.file(20))?;

        assert_eq!(stubs.written(&[]), Err(SnapshotError::Unavailable));
        assert!(!stubs.file(10).exists(), "hour 10 should be deleted");
        assert!(
            stubs.file(20).is_dir(),
            "failing hour 20 directory remains in place"
        );
        assert!(
            !stubs.file(30).exists(),
            "hour 30 after failing hour 20 must still be deleted"
        );
        Ok(())
    }
}
