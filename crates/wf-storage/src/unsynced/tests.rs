//! Every writer in the background syncs as it writes.

use std::sync::{Mutex, PoisonError};
use std::thread::{self, ThreadId};

/// What each sync that was due found unsynced, by the thread that wrote.
static SYNCED: Mutex<Vec<(ThreadId, u64)>> = Mutex::new(Vec::new());

pub(super) fn synced(bytes: u64) {
    let mut synced = SYNCED.lock().unwrap_or_else(PoisonError::into_inner);
    synced.push((thread::current().id(), bytes));
}

/// What the syncs due on this thread since the last call found unsynced.
pub(crate) fn taken() -> Vec<u64> {
    let here = thread::current().id();
    let mut synced = SYNCED.lock().unwrap_or_else(PoisonError::into_inner);
    let ours = synced.extract_if(.., |(thread, _)| *thread == here);
    ours.map(|(_, bytes)| bytes).collect()
}

#[cfg(test)]
mod suite {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use wf_ports::consensus::log::SnapshotStore;

    use super::super::Unsynced;
    use super::taken;
    use crate::backup::BackupDirectory;
    use crate::snapshot::files::SnapshotFiles;
    use crate::snapshot::files::group::GroupSnapshots;
    use crate::snapshot::files::stubs::StubFiles;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    const PIECE: usize = 1024;
    const PIECES: usize = 40;
    /// What may be unsynced: ten pieces.
    const MOST: u64 = 10 * 1024;

    static NEXT: AtomicU64 = AtomicU64::new(0);

    /// A directory that goes with its owner.
    struct Dir(PathBuf);

    impl Dir {
        fn new() -> std::io::Result<Self> {
            let number = NEXT.fetch_add(1, Ordering::Relaxed);
            let name = format!("wf-unsynced-{}-{number}", std::process::id());
            let path = std::env::temp_dir().join(name);
            std::fs::create_dir_all(&path)?;
            Ok(Self(path))
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            drop(std::fs::remove_dir_all(&self.0));
        }
    }

    /// That what was written since the last call was synced four times, with
    /// `most` pieces and what their file adds to them waiting each time.
    fn synced_as_written(writer: &str, most: u64) {
        let synced = taken();
        assert_eq!(synced.len(), 4, "{writer}: {synced:?}");
        for bytes in synced {
            assert!((MOST..most).contains(&bytes), "{writer}: {bytes}");
        }
    }

    #[test]
    fn a_writer_syncs_once_it_has_written_what_may_wait() {
        let mut unsynced = Unsynced::at_most(10);
        let due: Vec<bool> = [4, 5, 1, 9, 30, 0].map(|bytes| unsynced.due(bytes)).into();
        assert_eq!(due, [false, false, true, false, true, false]);
        assert_eq!(taken(), [10, 39]);
        let mut unlimited = Unsynced::default();
        assert!(!unlimited.due(1 << 40));
    }

    #[test]
    fn a_snapshot_and_its_side_files_are_synced_as_they_are_written() -> TestResult {
        let dir = Dir::new()?;
        let files = SnapshotFiles::open(&dir.0)?.with_unsynced(Unsynced::at_most(MOST));
        let piece = vec![7; PIECE];
        let more = MOST + 1024;
        let mut writing = files.begin(1, u64::try_from(PIECE * PIECES)?)?;
        for _ in 0..PIECES {
            writing.add(&piece)?;
        }
        synced_as_written("the snapshot", more);
        writing.finish()?;

        let mut images = files.gather(1, PIECE);
        for _ in 0..=PIECES {
            images.push(0, piece.clone())?;
        }
        synced_as_written("the images past the room in memory", more);
        // Where there is room, as much of them may wait: they are read back and
        // gone, and need never reach the disk.
        let room = 25 * PIECE;
        let mut images = files.gather(1, room);
        for _ in 0..25 + PIECES {
            images.push(0, piece.clone())?;
        }
        assert_eq!(taken(), [u64::try_from(room)?], "the images with room");

        let mut stubs = StubFiles::open(&dir.0)?.with_unsynced(Unsynced::at_most(MOST));
        for number in 0..PIECES {
            stubs.append(u64::try_from(number % 3)?, &piece)?;
        }
        synced_as_written("the stub files", more);
        Ok(())
    }

    #[test]
    fn a_group_snapshot_and_its_parts_are_synced_as_they_are_written() -> TestResult {
        let dir = Dir::new()?;
        let store = GroupSnapshots::open(&dir.0)?.with_unsynced(Unsynced::at_most(MOST));
        let mut sink = store.create(1)?;
        for _ in 0..PIECES {
            // Written at once, and not gathered into larger items.
            sink.write_all(&[7; PIECE])?;
            sink.flush()?;
        }
        synced_as_written("the group snapshot", MOST + 1024);
        for _ in 0..PIECES {
            sink.part(&[7; PIECE])?;
        }
        synced_as_written("its parts", MOST + 1024);
        sink.finish()?;
        Ok(())
    }

    #[test]
    fn a_backup_is_synced_as_it_is_written() -> TestResult {
        let dir = Dir::new()?;
        let id = "0192f7a8-0000-7000-8000-000000000001";
        let backup = BackupDirectory::open(&dir.0, id)?.with_unsynced(Unsynced::at_most(MOST));
        let mut log = backup.log();
        for number in 0..PIECES {
            log.append(0, u64::try_from(number * PIECE)?, &[7; PIECE])?;
        }
        synced_as_written("the log", MOST + 1024);
        // A large file comes in pieces of its own size.
        let source = dir.0.join("source");
        let length = PIECE * PIECES;
        std::fs::write(&source, vec![7; length])?;
        let length = u64::try_from(length)?;
        backup.store_into(&source, length, &mut Vec::new(), &mut || Ok(()))?;
        assert_eq!(taken(), [length], "a file of a base");
        Ok(())
    }
}
