//! A stub that left is never restored, whatever earliest removal a later
//! snapshot schedules (ADR-021): a snapshot names every stub file from the
//! hour of that removal on, so a stub that left from one of them stays
//! listed as gone for as long as its file can be named.

#[cfg(test)]
mod suite {
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use wf_application::commands::queue::Partition;
    use wf_storage::cold::{ColdQueue, ColdStore};
    use wf_storage::snapshot::files::stubs::StubFiles;

    use super::super::load::load;
    use super::super::restore::restore_stubs;
    use super::super::{encode_header, named, oldest_hour};
    use crate::supervision::shard::command::Logged;
    use crate::supervision::shard::state::{Captured, ShardState};

    pub(super) type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    pub(super) const HOUR: u64 = 3_600_000;
    pub(super) const RETENTION: u64 = 60_000;
    static NEXT: AtomicU64 = AtomicU64::new(0);

    fn directory(prefix: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_nanos());
        std::env::temp_dir().join(format!(
            "{prefix}-{}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ))
    }

    /// A directory that goes with its owner.
    pub(super) struct Dir(PathBuf);

    impl Dir {
        fn new(prefix: &str) -> Self {
            Self(directory(prefix))
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            drop(std::fs::remove_dir_all(&self.0));
        }
    }

    /// A shard that lists its stubs, as a node opens it, and the directory of
    /// its cold store.
    pub(super) fn shard() -> TestResult<(ShardState, Dir)> {
        let cold = Dir::new("wf-snapshot-stubs-cold");
        let store = ColdStore::open(&cold.0).map_err(debug)?;
        let queue = Arc::new(ColdQueue::spawn(&store).map_err(debug)?);
        let mut state = ShardState::new(RETENTION, (store, queue, (16 * 1024, Duration::ZERO)));
        state.list_stubs();
        Ok((state, cold))
    }

    /// Appends the `chunks` of new stubs to their stub files; returns the
    /// files the snapshot of `captured` names.
    pub(super) fn stage(
        stubs: &mut StubFiles,
        chunks: &[(u64, Vec<u8>)],
        captured: &[Captured],
    ) -> TestResult<Vec<(u64, u64)>> {
        for (hour, chunk) in chunks {
            stubs.append(*hour, chunk).map_err(debug)?;
        }
        Ok(named(stubs, captured)?)
    }

    /// One shard and the stub files its snapshots name, as a node keeps them.
    pub(super) struct Node {
        pub(super) state: ShardState,
        pub(super) stubs: StubFiles,
        _cold: Dir,
        directory: Arc<Dir>,
        written: Option<u64>,
        next: u64,
    }

    impl Node {
        pub(super) fn start() -> TestResult<Self> {
            let directory = Dir::new("wf-snapshot-stubs");
            let (state, cold) = shard()?;
            Ok(Self {
                state,
                stubs: StubFiles::open(&directory.0).map_err(debug)?,
                _cold: cold,
                directory: Arc::new(directory),
                written: None,
                next: 1,
            })
        }

        /// A Flow that finished and is removed at `removal`, as a stub.
        pub(super) fn finish(&mut self, id: &str, removal: u64) -> TestResult {
            self.finish_in(Partition::Auto(1), id, removal)
        }

        /// The same, in `partition`.
        pub(super) fn finish_in(
            &mut self,
            partition: Partition,
            id: &str,
            removal: u64,
        ) -> TestResult {
            self.create(partition, id, removal)?;
            self.state.cool();
            self.state.settle_cold(Duration::from_secs(5));
            Ok(())
        }

        /// The Flow, not yet a stub.
        pub(super) fn create(
            &mut self,
            partition: Partition,
            id: &str,
            removal: u64,
        ) -> TestResult {
            self.state.apply(&Logged::Create {
                now: removal.saturating_sub(RETENTION),
                partition,
                id: id.as_bytes().to_vec(),
                flow_type: b"jobs".to_vec(),
                state: b"completed".to_vec(),
                run_at: None,
                payload: Some(vec![7; 256]),
                priority: 0,
            })?;
            Ok(())
        }

        /// A snapshot as `Snapshots::take` takes it, after the shard's
        /// capture: its stubs appended to their files and the files it does
        /// not name deleted; returns its id and body.
        pub(super) fn snapshot(&mut self, now: u64) -> TestResult<(u64, Vec<u8>)> {
            let id = self.next;
            self.next = id.saturating_add(1);
            let oldest = oldest_hour(&self.stubs);
            let (image, chunks, captured) = self
                .state
                .image(now, (id, self.written), oldest)
                .ok_or("the shard could not capture")?;
            let named = stage(&mut self.stubs, &chunks, std::slice::from_ref(&captured))?;
            let mut body = encode_header(0, &named, std::slice::from_ref(&captured))?;
            body.extend_from_slice(&u64::try_from(image.len())?.to_be_bytes());
            body.extend_from_slice(&image);
            self.stubs.written(&named).map_err(debug)?;
            self.written = Some(id);
            Ok((id, body))
        }

        /// A snapshot that fails once its stubs are staged: they are
        /// appended again by the next.
        pub(super) fn failed_snapshot(&mut self, now: u64) -> TestResult {
            let id = self.next;
            self.next = id.saturating_add(1);
            let oldest = oldest_hour(&self.stubs);
            let (_, chunks, captured) = self
                .state
                .image(now, (id, self.written), oldest)
                .ok_or("the shard could not capture")?;
            stage(&mut self.stubs, &chunks, std::slice::from_ref(&captured))?;
            self.stubs.abandon();
            Ok(())
        }

        /// The hours of the stub files that exist.
        fn files(&self) -> Vec<u64> {
            self.stubs.lengths().into_keys().collect()
        }

        /// The ids of the stubs the shard holds, in order.
        pub(super) fn ids(&self) -> Vec<Vec<u8>> {
            self.state.stub_ids()
        }

        /// A node opened from snapshot `id`, `body`, with its stub files.
        pub(super) fn restart(&self, snapshot: (u64, &[u8])) -> TestResult<Self> {
            self.restart_on(snapshot, &|| true)
        }

        /// The same, on a disk that has `room` for big values or not.
        pub(super) fn restart_on(
            &self,
            (id, mut body): (u64, &[u8]),
            room: &dyn Fn() -> bool,
        ) -> TestResult<Self> {
            let mut stubs = StubFiles::open(&self.directory.0).map_err(debug)?;
            let (state, cold) = shard()?;
            let mut states = vec![state];
            load((&mut states, room), (id, &mut body), 1, &mut stubs)?;
            Ok(Self {
                state: states.pop().ok_or("no shard")?,
                stubs,
                _cold: cold,
                directory: Arc::clone(&self.directory),
                written: Some(id),
                next: id.saturating_add(1),
            })
        }
    }

    pub(super) fn names(ids: &[&str]) -> Vec<Vec<u8>> {
        ids.iter().map(|id| id.as_bytes().to_vec()).collect()
    }

    fn debug<E: std::fmt::Debug>(error: E) -> String {
        format!("{error:?}")
    }

    /// Two stubs in one hour's file, `x` removed first. It expires, and the
    /// next snapshot's earliest removal is past it, so that snapshot has no
    /// use for naming it; the file is named all the same, and a Flow that
    /// finishes later with a removal before `x`'s (a shorter retention, a
    /// client's clock gone back) brings the earliest removal back below it.
    #[test]
    fn a_stub_that_left_is_not_restored_once_the_earliest_removal_falls_below_it() -> TestResult {
        let mut node = Node::start()?;
        node.finish("x", HOUR + 100_000)?;
        node.finish("w", HOUR + 200_000)?;
        node.snapshot(HOUR + 120_000)?;
        assert_eq!(node.files(), vec![1], "both stubs are in the hour's file");

        assert!(node.state.sweep(HOUR + 150_000, 10).is_some());
        assert_eq!(node.state.stub_ids(), names(&["w"]), "x expired");
        node.snapshot(HOUR + 160_000)?;
        assert_eq!(node.files(), vec![1], "the file is named: w is in it");

        node.finish("early", HOUR - 940_000)?;
        let (id, body) = node.snapshot(HOUR + 170_000)?;
        assert_eq!(node.files(), vec![0, 1], "the earlier hour is named too");
        let restored = node.restart((id, &body))?;
        assert_eq!(restored.ids(), names(&["early", "w"]), "x came back");
        Ok(())
    }

    /// A restore skips the stubs that left before its snapshot's earliest
    /// removal, and the snapshot it takes next names the same files: those
    /// stubs are listed as gone again, whatever lower removal that snapshot
    /// then schedules. A snapshot that did not list them (one written
    /// without this) is restored here, as it was.
    #[test]
    fn a_stub_a_restore_skips_is_not_restored_by_the_next_snapshot() -> TestResult {
        let mut first = Node::start()?;
        first.finish("x", HOUR + 100_000)?;
        first.finish("w", HOUR + 200_000)?;
        first.snapshot(HOUR + 120_000)?;
        let named: Vec<(u64, u64)> = first.stubs.lengths().into_iter().collect();

        // The snapshot's earliest removal is `w`'s, and `x` is not listed
        // as gone.
        let mut stubs = StubFiles::open(&first.directory.0).map_err(debug)?;
        let (state, cold) = shard()?;
        let mut states = vec![state];
        restore_stubs(
            &mut states,
            (1, 1),
            (&[HOUR + 200_000], &mut HashMap::new()),
            (&first.stubs, &named),
        )?;
        stubs.adopt(&named).map_err(debug)?;
        let state = states.pop().ok_or("no shard")?;
        assert_eq!(state.stub_ids(), names(&["w"]), "x is skipped");

        let mut node = Node {
            state,
            stubs,
            _cold: cold,
            directory: Arc::clone(&first.directory),
            written: Some(1),
            next: 2,
        };
        node.finish("early", HOUR - 940_000)?;
        let (id, body) = node.snapshot(HOUR + 170_000)?;
        let restored = node.restart((id, &body))?;
        assert_eq!(restored.ids(), names(&["early", "w"]), "x came back");
        Ok(())
    }

    /// What a capture keeps is bounded by the stub files that exist: a stub
    /// that left stays listed while the file of its hour does, and not an
    /// hour longer or shorter.
    #[test]
    fn the_stubs_that_left_are_listed_until_their_hour_is_the_oldest_file_gone() -> TestResult {
        let mut node = Node::start()?;
        node.finish("x", HOUR + 100_000)?;
        node.finish("v", 2 * HOUR + 100_000)?;
        node.finish("late", 5 * HOUR + 100_000)?;
        node.snapshot(HOUR + 120_000)?;
        assert_eq!(node.files(), vec![1, 2, 5]);

        assert!(node.state.sweep(HOUR + 150_000, 10).is_some());
        node.snapshot(HOUR + 160_000)?;
        assert_eq!(node.files(), vec![2, 5], "the earliest removal is v's");
        assert_eq!(
            node.state.gone_count(),
            1,
            "x: its file was named until now"
        );

        node.snapshot(HOUR + 170_000)?;
        assert_eq!(
            node.state.gone_count(),
            0,
            "x: hour 1 is before the oldest file"
        );

        assert!(node.state.sweep(2 * HOUR + 150_000, 10).is_some());
        node.snapshot(2 * HOUR + 160_000)?;
        assert_eq!(node.files(), vec![5], "the earliest removal is late's");
        assert_eq!(node.state.gone_count(), 1, "v: hour 2 is the oldest file");

        node.snapshot(2 * HOUR + 170_000)?;
        assert_eq!(
            node.state.gone_count(),
            0,
            "v: hour 2 is before the oldest file"
        );
        Ok(())
    }

    /// The stubs that left in order are listed by the shard for the snapshots
    /// to come, not written into this one: a restore skips them below the
    /// earliest removal it schedules, and lists them as gone again.
    #[test]
    fn the_stubs_that_left_in_order_are_not_written_into_the_snapshot() -> TestResult {
        let mut node = Node::start()?;
        for n in 0..50 {
            node.finish(&format!("s{n:02}"), HOUR + 100_000 + n * 1_000)?;
        }
        node.finish("z", HOUR + 900_000)?;
        let (_, before) = node.snapshot(HOUR + 120_000)?;
        assert!(node.state.sweep(HOUR + 200_000, 100).is_some());
        let (id, after) = node.snapshot(HOUR + 210_000)?;
        assert_eq!(node.state.gone_count(), 50, "the shard lists them");
        assert!(
            after.len() < before.len() + 100,
            "50 stubs are in the image: {} bytes after {}",
            after.len(),
            before.len()
        );
        let restored = node.restart((id, &after))?;
        assert_eq!(restored.ids(), names(&["z"]));
        assert_eq!(
            restored.state.gone_count(),
            50,
            "a restore lists them again"
        );
        Ok(())
    }

    /// Two stubs with the same removal and the same place on disk are told
    /// apart by the order they were listed in: a cold file's id is used again
    /// once the highest files are gone before a restart, so a Flow that
    /// finishes later can have the identity of a stub that left, and must
    /// still be restored.
    #[test]
    fn a_stub_with_the_identity_of_one_that_left_is_restored() -> TestResult {
        let mut node = Node::start()?;
        node.finish("x", HOUR + 100_000)?;
        node.finish("z", HOUR + 200_000)?;
        node.snapshot(HOUR + 120_000)?;
        assert!(node.state.sweep(HOUR + 150_000, 10).is_some());
        let (id, body) = node.snapshot(HOUR + 160_000)?;

        // The node opens a new cold store: its first file is x's again.
        let mut node = node.restart((id, &body))?;
        node.finish("y", HOUR + 100_000)?;
        let (id, body) = node.snapshot(HOUR + 170_000)?;
        let restored = node.restart((id, &body))?;
        assert_eq!(restored.ids(), names(&["y", "z"]), "y was skipped as x");
        Ok(())
    }
}

mod model;
mod room;
mod shards;
mod users;
mod values;
