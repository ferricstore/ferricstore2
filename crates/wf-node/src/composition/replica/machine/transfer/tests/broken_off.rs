//! A snapshot that ends before its last shard (ADR-054): a shard drops the
//! Flows it had before it loads others, so that a member never holds both.
//! One whose load failed holds none, and must not pass for an empty one.

#[cfg(test)]
mod cases {
    use std::io::{self, Read};

    use wf_application::commands::flow::Term;
    use wf_ports::consensus::log::{Capture, SnapshotSource, SnapshotStore};
    use wf_storage::snapshot::files::group::GroupSnapshots;

    use super::super::super::{export, install};
    use super::super::suite::{TempDir, TestResult, finish_flows, get_flow};
    use crate::composition::router::Router;
    use crate::composition::{QueueNode, QueueNodeConfig};

    /// A snapshot whose reads fail once `left` bytes were read.
    struct BrokenOff {
        source: Box<dyn SnapshotSource>,
        left: u64,
    }

    impl Read for BrokenOff {
        fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
            if self.left == 0 {
                return Err(io::Error::other("the disk failed"));
            }
            let read = (&mut self.source).take(self.left).read(out)?;
            self.left = self.left.saturating_sub(u64::try_from(read).unwrap_or(0));
            Ok(read)
        }
    }

    impl SnapshotSource for BrokenOff {
        fn length(&self) -> u64 {
            self.source.length()
        }
    }

    fn snapshot(
        router: &std::sync::Arc<Router>,
        store: &GroupSnapshots,
        id: u64,
    ) -> Result<(), String> {
        let mut capture: Box<dyn Capture> = Box::new(export(router));
        let mut sink = store.create(id).map_err(|error| format!("{error:?}"))?;
        capture
            .write_to(&mut *sink)
            .map_err(|error| format!("{error:?}"))?;
        sink.finish().map_err(|error| format!("{error:?}"))?;
        capture.committed();
        store.adopt(id).map_err(|error| format!("{error:?}"))
    }

    #[test]
    fn a_shard_whose_load_failed_answers_nothing_until_one_succeeds() -> TestResult {
        let root = TempDir::new("broken-off")?;
        let store = GroupSnapshots::open(&root.0.join("snaps"))?;
        let config = QueueNodeConfig {
            shards: 4,
            snapshot_segments: 0,
            schedule_poll: None,
            ..QueueNodeConfig::default()
        };
        let node = QueueNode::open(&root.0.join("node"), config)?;
        let keys = finish_flows(&node, "kept", None, 256)?;
        let router = node.router.as_ref().ok_or("running node router")?;
        snapshot(router, &store, 1)?;

        let whole = store.open(1)?;
        let left = whole.length() / 2;
        let source = BrokenOff {
            source: whole,
            left,
        };
        assert!(install(router, Box::new(source)).is_err());

        for id in &keys {
            assert!(
                get_flow(&node, id, None).is_err(),
                "a shard that lost {id} answered"
            );
        }
        // An empty shard's export would put an empty snapshot in the place of
        // the member's last whole one.
        assert!(snapshot(router, &store, 2).is_err());

        install(router, store.open(1)?)?;
        for id in &keys {
            assert!(
                !matches!(get_flow(&node, id, None)?, Term::Nil),
                "{id} is missing after a whole snapshot"
            );
        }
        snapshot(router, &store, 3)?;
        Ok(())
    }
}
