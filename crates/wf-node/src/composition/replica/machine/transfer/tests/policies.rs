//! The policies of a snapshot whose first shard alone has them, as a member
//! of an earlier release writes it: every shard has them once it is installed.

#[cfg(test)]
mod cases {
    use std::sync::mpsc;
    use std::time::Duration;

    use wf_application::commands::flow::Term;
    use wf_ports::consensus::log::{Capture, SnapshotStore};
    use wf_storage::snapshot::files::group::GroupSnapshots;

    use super::super::super::{export, install};
    use super::super::suite::{TempDir, TestResult};
    use crate::composition::router::Router;
    use crate::composition::{QueueNode, QueueNodeConfig};
    use crate::supervision::shard::command::Logged;
    use crate::supervision::shard::{ReplayItem, Request};

    fn node(root: &TempDir, name: &str) -> TestResult<QueueNode> {
        let config = QueueNodeConfig {
            shards: 4,
            snapshot_segments: 0,
            schedule_poll: None,
            ..QueueNodeConfig::default()
        };
        Ok(QueueNode::open(&root.0.join(name), config)?)
    }

    /// The types shard `index` has a policy of.
    fn types(router: &Router, index: usize) -> TestResult<Vec<Vec<u8>>> {
        let (sender, told) = mpsc::channel();
        let done = Box::new(move |held| drop(sender.send(held)));
        router.send(index, Request::Policies { done });
        let held = told.recv_timeout(Duration::from_secs(20))??;
        Ok(held.iter().map(|held| held.flow_type.clone()).collect())
    }

    #[test]
    fn every_shard_has_the_policies_only_the_first_was_written_with() -> TestResult {
        let root = TempDir::new("policies")?;
        let older = node(&root, "older")?;
        let router = older.router.as_ref().ok_or("no router")?;
        let mut policy = Vec::new();
        Term::Map(vec![(b"max_active_ms".to_vec(), Term::Int(60_000))])
            .encode(&mut policy)
            .ok_or("no policy")?;
        let set = Logged::Policy {
            flow_type: b"t".to_vec(),
            generation: 1,
            policy,
        };
        let (sender, applied) = mpsc::channel();
        router.send(
            0,
            Request::Replay {
                items: vec![ReplayItem::Decoded(set)],
                done: Box::new(move |outcome| drop(sender.send(outcome))),
            },
        );
        applied.recv_timeout(Duration::from_secs(20))??;
        assert_eq!(types(router, 1)?, Vec::<Vec<u8>>::new());

        let store = GroupSnapshots::open(&root.0.join("snapshots"))?;
        let mut capture: Box<dyn Capture> = Box::new(export(router));
        let mut sink = store.create(1)?;
        capture.write_to(&mut *sink)?;
        sink.finish()?;
        store.adopt(1)?;
        let newer = node(&root, "newer")?;
        let router = newer.router.as_ref().ok_or("no router")?;
        install(router, store.open(1)?)?;
        for index in 0..4 {
            assert_eq!(types(router, index)?, [b"t"], "shard {index}");
        }
        Ok(())
    }
}
