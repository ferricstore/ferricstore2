//! A shard that led while its member dropped the parts it exported (ADR-046):
//! a leader takes no capture of its own and adopts its copy of a follower's
//! offered snapshot (ADR-023), which names none of the parts its shards wrote
//! while they followed, so its store collects them. Once the shards follow
//! again, their next export must not name those parts.

#[cfg(test)]
mod cases {
    use std::io::Write;
    use std::sync::mpsc;
    use std::time::Duration;

    use wf_application::commands::flow::Term;
    use wf_ports::consensus::log::{Capture, SnapshotStore};
    use wf_storage::snapshot::files::group::GroupSnapshots;

    use super::super::super::{export, install};
    use super::super::on_disk::probe::wait_for_disk;
    use super::super::suite::{TempDir, TestResult, finish_flows, get_flow, part_count};
    use crate::composition::router::Router;
    use crate::composition::{QueueNode, QueueNodeConfig};
    use crate::supervision::shard::{Done, Request};

    /// Sends each of `router`'s shards the request `make` builds, and waits
    /// for every answer.
    fn every_shard(router: &Router, make: impl Fn(Done<()>) -> Request) -> TestResult {
        let (answers, answered) = mpsc::channel();
        for index in 0..router.shards.len() {
            let answers = answers.clone();
            router.send(
                index,
                make(Box::new(move |result| {
                    let _sent = answers.send(result);
                })),
            );
        }
        for _ in 0..router.shards.len() {
            answered.recv_timeout(Duration::from_secs(20))??;
        }
        Ok(())
    }

    /// Takes snapshot `id` of `router`'s shards into `store` and adopts it.
    fn snapshot(router: &std::sync::Arc<Router>, store: &GroupSnapshots, id: u64) -> TestResult {
        let mut capture: Box<dyn Capture> = Box::new(export(router));
        let mut sink = store.create(id)?;
        capture
            .write_to(&mut *sink)
            .map_err(|error| format!("snapshot {id} was not written: {error}"))?;
        let _len = sink.finish()?;
        capture.committed();
        store.adopt(id)?;
        Ok(())
    }

    /// Has the store adopt snapshot `id`, which names none of the parts the
    /// shards wrote, as a leader adopts its copy of a follower's (ADR-023).
    fn adopt_offered(store: &GroupSnapshots, id: u64) -> TestResult {
        let mut offered = store.create(id)?;
        offered.write_all(b"a follower's snapshot, with parts of its own")?;
        let _len = offered.finish()?;
        store.adopt(id)?;
        Ok(())
    }

    fn lead(router: &Router) -> TestResult {
        every_shard(router, |done| Request::Live {
            policies: Vec::new(),
            done,
        })
    }

    fn follow(router: &Router) -> TestResult {
        every_shard(router, |done| Request::Quiet { done })
    }

    /// A node of four shards and its finished Flows' keys, with snapshot 1
    /// taken into `store` while it followed: each shard wrote parts.
    fn followed(root: &TempDir, store: &GroupSnapshots) -> TestResult<(QueueNode, Vec<String>)> {
        let node = QueueNode::open(&root.0.join("src"), config())?;
        let keys = finish_flows(&node, "led", None, 512)?;
        wait_for_disk(&node)?;
        let router = node.router.as_ref().ok_or("running node router")?;
        snapshot(router, store, 1)?;
        assert!(
            part_count(&root.0.join("snaps"))? >= 4,
            "expected at least one part per shard"
        );
        Ok((node, keys))
    }

    fn config() -> QueueNodeConfig {
        QueueNodeConfig {
            shards: 4,
            snapshot_segments: 0,
            schedule_poll: None,
            ..QueueNodeConfig::default()
        }
    }

    /// Installs snapshot `id` into a fresh node, which then holds every Flow
    /// of `keys`.
    fn installs_whole(
        root: &TempDir,
        store: &GroupSnapshots,
        id: u64,
        keys: &[String],
    ) -> TestResult {
        let dst = QueueNode::open(&root.0.join(format!("dst-{id}")), config())?;
        let dst_router = dst.router.as_ref().ok_or("dst router")?;
        install(dst_router, store.open(id)?)?;
        for id in keys {
            assert!(
                !matches!(get_flow(&dst, id, None)?, Term::Nil),
                "flow {id} missing after install"
            );
        }
        Ok(())
    }

    #[test]
    fn a_shard_that_led_while_its_parts_were_dropped_writes_them_again_once_it_follows()
    -> TestResult {
        let root = TempDir::new("led")?;
        let snap_dir = root.0.join("snaps");
        let store = GroupSnapshots::open(&snap_dir)?;
        let (node, keys) = followed(&root, &store)?;
        let router = node.router.as_ref().ok_or("running node router")?;

        // It leads, and adopts a snapshot that names none of those parts.
        lead(router)?;
        adopt_offered(&store, 2)?;
        assert_eq!(
            part_count(&snap_dir)?,
            0,
            "the store keeps no part the adopted snapshot does not name"
        );

        // It follows again: the next export writes every finished Flow again.
        follow(router)?;
        snapshot(router, &store, 3)?;
        assert!(
            part_count(&snap_dir)? >= 4,
            "expected the finished Flows in new parts"
        );
        installs_whole(&root, &store, 3, &keys)
    }

    /// A member being promoted may export once a shard took `Live` and before
    /// the member serves (the export then reaches the shard after it): the
    /// parts that export writes go too when the leader adopts a follower's
    /// snapshot.
    #[test]
    fn a_shard_that_exports_while_it_leads_still_writes_its_flows_again_once_it_follows()
    -> TestResult {
        let root = TempDir::new("led-export")?;
        let snap_dir = root.0.join("snaps");
        let store = GroupSnapshots::open(&snap_dir)?;
        let (node, keys) = followed(&root, &store)?;
        let router = node.router.as_ref().ok_or("running node router")?;

        lead(router)?;
        snapshot(router, &store, 2)?;
        adopt_offered(&store, 3)?;
        assert_eq!(
            part_count(&snap_dir)?,
            0,
            "the store keeps no part the adopted snapshot does not name"
        );

        follow(router)?;
        snapshot(router, &store, 4)?;
        installs_whole(&root, &store, 4, &keys)
    }
}
