#[cfg(test)]
mod suite {
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::mpsc::SyncSender;
    use std::thread;
    use std::time::Duration;

    use wf_storage::snapshot::files::SnapshotFiles;
    use wf_storage::snapshot::files::stubs::StubFiles;

    use super::super::{EACH, in_turns, shares};
    use crate::supervision::shard::state::{Captured, Piece};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    static NEXT: AtomicU64 = AtomicU64::new(0);

    struct Dir(PathBuf);

    impl Drop for Dir {
        fn drop(&mut self) {
            drop(std::fs::remove_dir_all(&self.0));
        }
    }

    fn files() -> TestResult<(SnapshotFiles, StubFiles, Dir)> {
        let directory = std::env::temp_dir().join(format!(
            "wf-capture-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        let files = SnapshotFiles::open(&directory).map_err(|error| format!("{error:?}"))?;
        let stubs = StubFiles::open(&directory).map_err(|error| format!("{error:?}"))?;
        Ok((files, stubs, Dir(directory)))
    }

    fn nothing_beside() -> Captured {
        Captured {
            low_hour: 0,
            level: 1,
        }
    }

    /// Sends three blocks for `shard`, each as many bytes as its place.
    fn three_blocks(blocks: &SyncSender<(u16, Piece)>, shard: u16) {
        for block in 0..3 {
            thread::sleep(Duration::from_millis(5));
            let bytes = vec![block; usize::from(shard) + 1];
            drop(blocks.send((shard, Piece::Image(bytes))));
        }
    }

    /// The most shards that captured at once when seven do, `together` at a time,
    /// their images checked.
    fn most_at_once(together: usize) -> TestResult<usize> {
        let (files, mut stubs, _dir) = files()?;
        let mut images = files.gather(7, usize::MAX);
        let (now, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let mut shards = Vec::new();
        let captured = in_turns(
            (7, together),
            (&mut images, &mut stubs),
            |index, blocks, done| {
                let (now, most) = (Arc::clone(&now), Arc::clone(&most));
                shards.push(thread::spawn(move || {
                    most.fetch_max(now.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                    let shard = u16::try_from(index).unwrap_or(u16::MAX);
                    three_blocks(&blocks, shard);
                    now.fetch_sub(1, Ordering::SeqCst);
                    drop(blocks);
                    done(Ok(nothing_beside()));
                }));
            },
        )
        .map_err(|error| format!("{error:?}"))?;
        for shard in shards {
            shard.join().map_err(|_| "a shard panicked")?;
        }
        assert_eq!(captured.len(), 7);
        for index in 0..7 {
            assert_eq!(images.length(index), 3 * (index as u64 + 1));
        }
        Ok(most.load(Ordering::SeqCst))
    }

    #[test]
    fn shards_capture_as_many_at_a_time_as_there_is_room_for() -> TestResult {
        assert_eq!(most_at_once(1)?, 1);
        let three = most_at_once(3)?;
        assert!((2..=3).contains(&three), "{three} at once");
        let all = most_at_once(7)?;
        assert!(all > 3, "{all} at once");
        Ok(())
    }

    #[test]
    fn a_shard_that_gives_no_capture_fails_the_snapshot() -> TestResult {
        let (files, mut stubs, _dir) = files()?;
        let mut images = files.gather(3, usize::MAX);
        let captured = in_turns((3, 1), (&mut images, &mut stubs), |index, blocks, done| {
            if index != 1 {
                drop(blocks);
                done(Ok(nothing_beside()));
            }
        });
        assert!(captured.is_err());
        Ok(())
    }

    #[test]
    fn what_the_shards_take_and_what_stays_in_memory_share_the_room() {
        // All at once, and all of it in memory, on a node that does not look.
        assert_eq!(shares(usize::MAX, 16).0, 16);
        assert!(shares(usize::MAX, 16).1 > usize::MAX / 2);
        // Nearly none: one after the other, over the disk.
        assert_eq!(shares(0, 16), (1, 0));
        assert_eq!(shares(EACH, 16), (1, 0));
        assert_eq!(shares(8 * EACH, 16), (4, 4 * EACH));
        assert_eq!(shares(8 * EACH, 2), (2, 6 * EACH));
    }
}
