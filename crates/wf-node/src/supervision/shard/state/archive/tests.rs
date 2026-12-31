//! Finished Flows that wait for the archive: which they are, that a snapshot
//! still has them, and that only what a pack has goes.

#[cfg(test)]
mod suite {
    use std::sync::Arc;

    use wf_application::commands::flow::policy::{FlowPolicy, Installed};
    use wf_application::commands::queue::Partition;
    use wf_storage::cold::Location;

    use super::super::super::export::tests::suite::{shard, stub_image};
    use super::super::super::removals::Waiting;
    use super::super::{Image, Imaged, LOOK, Most, Packed, Parts, ShardState, flow_key};
    use crate::supervision::shard::command::Logged;
    use crate::supervision::shard::image;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    const ALL: Most = Most {
        flows: usize::MAX,
        bytes: u64::MAX,
    };

    /// Gives `flow_type` a policy with this class, or without one.
    fn class(state: &mut ShardState, flow_type: &str, (class, generation): (Option<&str>, u64)) {
        let policy = FlowPolicy {
            archive: class.map(str::to_owned),
            ..FlowPolicy::default()
        };
        if let Ok(installed) = Installed::new(flow_type.into(), generation, policy) {
            state.install_policy(Arc::new(installed));
        }
    }

    /// A finished Flow of `flow_type` on disk, removed at `removal`; its image
    /// takes 40 bytes.
    fn finished(state: &mut ShardState, (flow_type, id): (&str, &str), removal: u64) -> Parts {
        let mut stub = stub_image(1, removal.saturating_mul(100));
        stub.id = id.into();
        stub.flow_type = flow_type.into();
        stub.removal = removal;
        let key = (stub.partition.clone(), stub.id.clone());
        assert!(state.restore_stub(stub).is_some());
        key
    }

    fn ids(change: Option<Logged>) -> Vec<String> {
        let Some(Logged::Expire { keys, .. }) = change else {
            return Vec::new();
        };
        let ids = keys.into_iter();
        ids.map(|(_, id)| String::from_utf8_lossy(&id).into_owned())
            .collect()
    }

    fn taken(state: &ShardState, class: &str) -> Vec<String> {
        let taken = state.take_aside(class, None, ALL).into_iter();
        taken
            .map(|flow| String::from_utf8_lossy(&flow.key.1).into_owned())
            .collect()
    }

    fn at(removal: u64) -> Location {
        Location {
            file: 1,
            offset: removal.saturating_mul(100),
            length: 40,
        }
    }

    #[test]
    fn a_due_flow_whose_type_has_a_class_is_set_aside_and_the_others_go() -> TestResult {
        let mut state = shard()?;
        class(&mut state, "kept", (Some("audit"), 1));
        class(&mut state, "plain", (None, 1));
        for (flow_type, id, removal) in [
            ("kept", "k1", 101),
            ("plain", "p1", 102),
            ("kept", "k2", 103),
            ("none", "n1", 104),
            ("kept", "k3", 105),
            ("kept", "later", 900),
        ] {
            finished(&mut state, (flow_type, id), removal);
        }
        // One that is set aside takes the place of none that goes.
        assert_eq!(ids(state.sweep(500, 1)), ["p1"]);
        assert_eq!(taken(&state, "audit"), ["k1"]);
        assert_eq!(ids(state.sweep(500, 2)), ["n1"]);
        assert_eq!(taken(&state, "audit"), ["k1", "k2", "k3"]);
        let waiting = Waiting {
            flows: 3,
            bytes: 120,
            since: 101,
        };
        assert_eq!(state.waiting(), [("audit".to_owned(), waiting)].into());
        assert_eq!(state.records.stubs().count(), 4);
        Ok(())
    }

    #[test]
    fn a_cleanup_sets_aside_and_counts_only_what_it_removed() -> TestResult {
        let mut state = shard()?;
        class(&mut state, "kept", (Some("audit"), 1));
        for (flow_type, id, removal) in [("kept", "k1", 101), ("plain", "p1", 102)] {
            finished(&mut state, (flow_type, id), removal);
        }
        let (cleaned, logged) = state.cleanup(500, 500, 10);
        assert_eq!((cleaned.flows, cleaned.more), (1, false));
        assert_eq!((cleaned.aside, cleaned.taken()), (1, 1));
        assert_eq!(ids(logged.into_iter().next()), ["p1"]);
        assert_eq!(taken(&state, "audit"), ["k1"]);
        Ok(())
    }

    /// The limit is of those that go: one with many ahead of it that wait goes
    /// too, and no turn looks at them all.
    #[test]
    fn a_cleanup_gets_past_those_it_sets_aside() -> TestResult {
        let mut state = shard()?;
        class(&mut state, "kept", (Some("audit"), 1));
        let many = u64::try_from(LOOK)?.saturating_add(1);
        for number in 0..many {
            finished(&mut state, ("kept", &format!("k{number}")), 101 + number);
        }
        finished(&mut state, ("plain", "p1"), 101 + many);
        finished(&mut state, ("plain", "p2"), 102 + many);
        let (cleaned, logged) = state.cleanup(5_000, 5_000, 1);
        assert_eq!((cleaned.flows, cleaned.aside), (0, many - 1));
        assert!(cleaned.more && logged.is_empty());
        let (cleaned, logged) = state.cleanup(5_000, 5_000, 1);
        assert_eq!((cleaned.flows, cleaned.aside, cleaned.more), (1, 1, true));
        assert_eq!(ids(logged.into_iter().next()), ["p1"]);
        // With none left to remove, those that are due stay for the next one.
        let (cleaned, _) = state.cleanup(5_000, 5_000, 0);
        assert_eq!((cleaned.flows, cleaned.aside, cleaned.more), (0, 0, true));
        Ok(())
    }

    /// A snapshot takes every stub for gone whose removal is before the first
    /// one still scheduled: one set aside is scheduled no more, and there.
    #[test]
    fn a_snapshot_has_what_waits() -> TestResult {
        let mut state = shard()?;
        state.list_stubs();
        class(&mut state, "kept", (Some("audit"), 1));
        for (flow_type, id, removal) in [
            ("kept", "k1", 101),
            ("plain", "p1", 102),
            ("plain", "p2", 900),
        ] {
            finished(&mut state, (flow_type, id), removal);
        }
        assert_eq!(ids(state.sweep(500, 10)), ["p1"]);
        let mut captured = state;
        let stubs = captured
            .capture_stubs((1, None), 0, &mut |_, _| true)
            .ok_or("no capture")?;
        let section = image::listed::decode_section(&stubs.section).ok_or("no section")?;
        assert_eq!(section.low, 101);
        assert_eq!(section.gone, [(102, at(102))]);
        assert_eq!(stubs.low_hour, 0);
        Ok(())
    }

    #[test]
    fn a_flow_whose_type_leaves_its_class_is_due_again() -> TestResult {
        let mut state = shard()?;
        class(&mut state, "one", (Some("audit"), 1));
        class(&mut state, "two", (Some("audit"), 1));
        for (flow_type, id, removal) in [("one", "a", 101), ("two", "b", 102), ("one", "c", 103)] {
            finished(&mut state, (flow_type, id), removal);
        }
        assert_eq!(ids(state.sweep(500, 10)), Vec::<String>::new());
        class(&mut state, "one", (Some("cold"), 2));
        assert_eq!(taken(&state, "audit"), ["b"]);
        assert_eq!(ids(state.sweep(500, 10)), Vec::<String>::new());
        assert_eq!(taken(&state, "cold"), ["a", "c"]);
        class(&mut state, "one", (None, 3));
        assert_eq!(ids(state.sweep(500, 10)), ["a", "c"]);
        assert_eq!(taken(&state, "audit"), ["b"]);
        Ok(())
    }

    #[test]
    fn a_flow_that_leaves_its_slot_waits_no_more() -> TestResult {
        let mut state = shard()?;
        class(&mut state, "kept", (Some("audit"), 1));
        let (partition, id) = finished(&mut state, ("kept", "a"), 101);
        finished(&mut state, ("kept", "b"), 102);
        assert_eq!(ids(state.sweep(500, 10)), Vec::<String>::new());
        assert!(state.take_slot_with_id(&flow_key(partition, id)).is_none());
        assert_eq!(taken(&state, "audit"), ["b"]);
        let waiting = Waiting {
            flows: 1,
            bytes: 40,
            since: 102,
        };
        assert_eq!(state.waiting(), [("audit".to_owned(), waiting)].into());
        Ok(())
    }

    #[test]
    fn what_waits_is_taken_in_parts() -> TestResult {
        let mut state = shard()?;
        class(&mut state, "kept", (Some("audit"), 1));
        for (id, removal) in [("a", 101), ("b", 102), ("c", 103), ("d", 104)] {
            finished(&mut state, ("kept", id), removal);
        }
        assert_eq!(ids(state.sweep(500, 10)), Vec::<String>::new());
        let two = Most {
            flows: 2,
            bytes: u64::MAX,
        };
        let first = state.take_aside("audit", None, two);
        assert_eq!(first.len(), 2);
        let last = first.last().ok_or("none")?;
        assert_eq!(last.image, Image::Cold(at(102)));
        // 40 bytes each: the second makes it 41 or more.
        let bytes = Most {
            flows: 10,
            bytes: 41,
        };
        let more = state.take_aside("audit", Some(last.ends), bytes);
        let more: Vec<_> = more.into_iter().map(|flow| flow.key.1).collect();
        assert_eq!(more, [b"c", b"d"]);
        assert_eq!(state.take_aside("cold", None, two), Vec::new());
        Ok(())
    }

    #[test]
    fn only_what_a_pack_has_unchanged_goes() -> TestResult {
        let mut state = shard()?;
        class(&mut state, "kept", (Some("audit"), 1));
        let same = finished(&mut state, ("kept", "same"), 101);
        let moved = finished(&mut state, ("kept", "moved"), 102);
        finished(&mut state, ("kept", "other"), 103);
        assert_eq!(ids(state.sweep(500, 10)), Vec::<String>::new());
        let packed = |key: &Parts, image| Packed {
            key: key.clone(),
            image,
        };
        let gone = (Partition::Auto(3), b"gone".to_vec());
        let change = state.remove_packed(
            600,
            vec![
                packed(&same, Imaged::Cold(at(101))),
                packed(&moved, Imaged::Cold(at(777))),
                packed(
                    &moved,
                    Imaged::Here {
                        version: 1,
                        ends: (101, 0),
                    },
                ),
                packed(&gone, Imaged::Cold(at(101))),
            ],
        );
        assert_eq!(ids(change), ["same"]);
        assert_eq!(taken(&state, "audit"), ["moved", "other"]);
        assert_eq!(state.remove_packed(600, Vec::new()), None);
        Ok(())
    }
}
