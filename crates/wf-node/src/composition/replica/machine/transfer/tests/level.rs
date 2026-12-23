//! The format level a group's snapshot carries (ADR-047): none at the oldest,
//! whose snapshots are as releases from before the gate write them, and above
//! it a start those releases refuse, since their shard count is never zero.

#[cfg(test)]
mod cases {
    use std::collections::BTreeMap;
    use std::io::Read;
    use std::time::{Duration, Instant};

    use wf_application::commands::queue::QueueService;
    use wf_consensus::group::{MAX_FRAME_BYTES, NEWEST, OLDEST};
    use wf_ports::consensus::log::{Capture, SnapshotStore};
    use wf_storage::snapshot::files::group::GroupSnapshots;

    use super::super::super::{export, install};
    use super::super::suite::{TempDir, TestResult, call};
    use crate::composition::{QueueNode, QueueNodeConfig, Replica};

    const SHARDS: u16 = 4;

    /// The one member of a group of its own, once it leads.
    fn member(root: &TempDir, name: &str) -> TestResult<QueueNode> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let config = QueueNodeConfig {
            shards: SHARDS,
            snapshot_segments: 0,
            schedule_poll: None,
            ..QueueNodeConfig::default()
        };
        let replica = Replica {
            id: 1,
            peers: BTreeMap::from([(1, listener.local_addr()?.to_string())]),
            voter: true,
            listener,
            snapshot_every: 0,
            keep_logs: 0,
            max_frame_bytes: MAX_FRAME_BYTES,
        };
        let node = QueueNode::open_replicated(&root.0.join(name), config, replica)?;
        let until = Instant::now() + Duration::from_secs(20);
        while !node
            .router
            .as_ref()
            .is_some_and(|router| router.role.serves())
        {
            if Instant::now() > until {
                return Err("the member does not lead".into());
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        Ok(node)
    }

    /// Takes snapshot `id` of `node` into `store`; its first six bytes.
    fn start(node: &QueueNode, store: &GroupSnapshots, id: u64) -> TestResult<[u8; 6]> {
        let router = node.router.as_ref().ok_or("no router")?;
        let mut capture: Box<dyn Capture> = Box::new(export(router));
        let mut sink = store.create(id)?;
        capture
            .write_to(&mut *sink)
            .map_err(|error| error.to_string())?;
        let _length = sink.finish()?;
        capture.committed();
        let mut start = [0; 6];
        store.open(id)?.read_exact(&mut start)?;
        Ok(start)
    }

    fn active(node: &QueueNode) -> TestResult<u16> {
        Ok(node.router.as_ref().ok_or("no router")?.level.get())
    }

    #[test]
    fn a_snapshot_carries_the_level_once_it_is_past_the_oldest() -> TestResult {
        let root = TempDir::new("level")?;
        let store = GroupSnapshots::open(&root.0.join("snaps"))?;
        let node = member(&root, "raised")?;
        assert_eq!(active(&node)?, OLDEST);
        let before = start(&node, &store, 1)?;
        assert_eq!(before.first_chunk(), Some(&SHARDS.to_be_bytes()));

        assert_eq!(call(|reply| node.finalize_upgrade(reply))?, Ok(Ok(NEWEST)));
        let mut expected = Vec::new();
        for number in [0, NEWEST, SHARDS] {
            expected.extend_from_slice(&number.to_be_bytes());
        }
        assert_eq!(start(&node, &store, 2)?.as_slice(), expected);

        // A member that installs it holds the level; one from before the
        // raise leaves the level as it is, since it never goes down.
        let other = member(&root, "installed")?;
        let router = other.router.as_ref().ok_or("no router")?;
        install(router, store.open(1)?)?;
        assert_eq!(active(&other)?, OLDEST);
        install(router, store.open(2)?)?;
        assert_eq!(active(&other)?, NEWEST);
        assert_eq!(start(&other, &store, 3)?.as_slice(), expected);
        install(router, store.open(1)?)?;
        assert_eq!(active(&other)?, NEWEST);
        Ok(())
    }

    #[test]
    fn a_snapshot_of_a_level_past_this_release_is_refused_by_its_number() -> TestResult {
        let root = TempDir::new("level-newer")?;
        let store = GroupSnapshots::open(&root.0.join("snaps"))?;
        let node = member(&root, "older")?;
        let newer = NEWEST.saturating_add(1);
        let mut sink = store.create(1)?;
        for number in [0, newer, SHARDS] {
            std::io::Write::write_all(&mut sink, &number.to_be_bytes())?;
        }
        let _length = sink.finish()?;
        let router = node.router.as_ref().ok_or("no router")?;
        let refused = install(router, store.open(1)?)
            .err()
            .ok_or("installed")?
            .to_string();
        assert!(
            refused.contains(&format!("format level {newer}")),
            "{refused}"
        );
        assert_eq!(active(&node)?, OLDEST);
        Ok(())
    }

    fn write_header(store: &GroupSnapshots, id: u64, words: [u16; 3]) -> TestResult {
        let mut sink = store.create(id)?;
        for number in words {
            std::io::Write::write_all(&mut sink, &number.to_be_bytes())?;
        }
        let _length = sink.finish()?;
        Ok(())
    }

    #[test]
    fn a_levelled_snapshot_with_zero_or_oldest_level_is_refused() -> TestResult {
        let root = TempDir::new("level-invalid")?;
        let store = GroupSnapshots::open(&root.0.join("snaps"))?;
        let node = member(&root, "invalid")?;
        let router = node.router.as_ref().ok_or("no router")?;
        for (id, bad) in [(1_u64, 0_u16), (2_u64, OLDEST)] {
            write_header(&store, id, [0, bad, SHARDS])?;
            let refused = install(router, store.open(id)?)
                .err()
                .ok_or("installed")?
                .to_string();
            assert!(
                refused.contains(&format!("invalid levelled format level {bad}")),
                "{refused}"
            );
            assert_eq!(active(&node)?, OLDEST);
        }
        Ok(())
    }
}
