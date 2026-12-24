//! A stub is told from one that left by the shard that listed it and the
//! order of the stub file: stubs of different shards can have the same
//! removal and the same place on disk once a cold file's id is used again,
//! and so can the stubs of one shard.

#[cfg(test)]
mod cases {
    use wf_application::commands::queue::Partition;

    use super::super::suite::{HOUR, Node, TestResult, names, shard};
    use crate::composition::router::shard_index;
    use crate::composition::snapshot::restore::{Gone, restore_stubs};
    use crate::composition::snapshot::stage;
    use crate::supervision::shard::image;
    use crate::supervision::shard::state::Captured;

    const REMOVAL: u64 = HOUR + 100_000;

    /// What a shard holds after the restore: its stubs, and how many it lists
    /// as gone.
    struct Restored {
        ids: Vec<Vec<u8>>,
        listed: usize,
    }

    /// What the stubs of the Flows `x0`, `x1`... (`x{n}` in `partitions[n]`)
    /// become when a snapshot of `count` shards names them in one stub file,
    /// in the order `order` gives. They finish with one removal and have one
    /// place on disk (cold stores that begin alike stand for one that began
    /// again). Each of `lows` is the earliest removal a shard scheduled;
    /// each of `gone` the number of times a shard listed that removal and
    /// place as gone.
    fn restore_together(
        (partitions, count): (&[Partition], u16),
        (order, lows): (&[usize], &[u64]),
        gone: &[(usize, usize)],
    ) -> TestResult<Vec<Restored>> {
        let mut nodes = Vec::new();
        let mut captured: Vec<Option<Captured>> = Vec::new();
        for (index, partition) in partitions.iter().enumerate() {
            let mut node = Node::start()?;
            node.finish_in(partition.clone(), &format!("x{index}"), REMOVAL)?;
            let image = node.state.image(HOUR + 120_000, (1, None), u64::MAX);
            captured.push(image.map(|(_, captured)| captured));
            nodes.push(node);
        }
        let mut ordered = Vec::new();
        for &index in order {
            let part = captured.get_mut(index).and_then(Option::take);
            ordered.push(part.ok_or("the shard could not capture")?);
        }
        let mut places = ordered
            .iter()
            .flat_map(|part| &part.chunks)
            .map(|(_, chunk)| {
                image::listed::decode_chunk(chunk)
                    .and_then(|stubs| stubs.into_iter().next())
                    .map(|stub| (stub.removal, stub.location))
            });
        let place = places.next().flatten().ok_or("no stub")?;
        for other in places {
            assert_eq!(other, Some(place), "the same removal and place");
        }
        // The directory of the stub files goes with its node.
        let stubs = &mut nodes.first_mut().ok_or("no node")?.stubs;
        let named = stage(stubs, &ordered)?;
        let mut states = Vec::new();
        let mut colds = Vec::new();
        for _ in 0..count {
            let (state, cold) = shard()?;
            states.push(state);
            colds.push(cold);
        }
        let mut listings = Gone::new();
        for &(shard, listed) in gone {
            listings.insert((shard, place.0, place.1), listed);
        }
        restore_stubs(
            &mut states,
            (count, count),
            (lows, &mut listings),
            (&*stubs, &named),
        )?;
        Ok(states
            .iter()
            .map(|state| Restored {
                ids: state.stub_ids(),
                listed: state.gone_count(),
            })
            .collect())
    }

    /// A partition of each of two shards.
    fn partitions() -> TestResult<[Partition; 2]> {
        let mut found: [Option<Partition>; 2] = [None, None];
        for n in 0..64 {
            let partition = Partition::parse(format!("p{n}").as_bytes());
            if let Some(slot) = shard_index(&partition, 2).and_then(|index| found.get_mut(index)) {
                slot.get_or_insert(partition);
            }
        }
        let [Some(first), Some(second)] = found else {
            return Err("no partition for a shard".into());
        };
        Ok([first, second])
    }

    /// A stub below the earliest removal its shard scheduled was never listed
    /// as gone by it: it takes no listing of another shard's stub that has its
    /// removal and place, so that stub that left is not restored.
    #[test]
    fn a_stub_skipped_below_its_shards_low_takes_no_listing_of_another_shard() -> TestResult {
        // Shard 1's stub is first in the file and below its shard's low;
        // shard 0's stub, after it, left.
        let partitions = partitions()?;
        let restored = restore_together((&partitions, 2), (&[1, 0], &[HOUR, 2 * HOUR]), &[(0, 1)])?;
        let [first, second] = restored.as_slice() else {
            return Err("two shards".into());
        };
        assert_eq!(first.ids, names(&[]), "shard 0's stub left");
        assert_eq!(second.ids, names(&[]), "shard 1's stub is below its low");
        assert_eq!(
            (first.listed, second.listed),
            (1, 1),
            "both are listed as gone again"
        );
        Ok(())
    }

    /// A listing is of the stub that left in its own shard: another shard's
    /// stub with the same removal and place, ahead of it in the stub file, is
    /// still restored.
    #[test]
    fn a_listing_is_spent_on_a_stub_of_the_shard_that_listed_it() -> TestResult {
        let partitions = partitions()?;
        let restored = restore_together((&partitions, 2), (&[1, 0], &[HOUR, HOUR]), &[(0, 1)])?;
        let [first, second] = restored.as_slice() else {
            return Err("two shards".into());
        };
        assert_eq!(first.ids, names(&[]), "x0 left");
        assert_eq!(second.ids, names(&["x1"]), "x1 is live, listed before x0");
        assert_eq!((first.listed, second.listed), (1, 0));
        Ok(())
    }

    /// A shard that lists a removal and place twice (two stubs that left)
    /// skips two stubs, the first two in the stub file, and restores the
    /// third.
    #[test]
    fn each_listing_skips_one_stub() -> TestResult {
        let partitions = [Partition::Auto(1), Partition::Auto(1), Partition::Auto(1)];
        let restored = restore_together((&partitions, 1), (&[0, 1, 2], &[HOUR]), &[(0, 2)])?;
        let [only] = restored.as_slice() else {
            return Err("one shard".into());
        };
        assert_eq!(only.ids, names(&["x2"]), "the third is the one that stayed");
        assert_eq!(only.listed, 2, "the two that left are listed again");
        Ok(())
    }

    /// A snapshot that lists one removal and place twice, for two stubs that
    /// left, skips two stubs: the one the Flow that took the place of the
    /// first left too.
    #[test]
    fn a_snapshot_that_lists_one_identity_twice_skips_two_stubs() -> TestResult {
        let mut node = Node::start()?;
        node.finish("x", HOUR + 100_000)?;
        node.finish("z", HOUR + 900_000)?;
        node.snapshot(HOUR + 120_000)?;
        assert!(node.state.sweep(HOUR + 150_000, 10).is_some());
        let (id, body) = node.snapshot(HOUR + 160_000)?;

        // The node opens a new cold store: y has the place x had.
        let mut node = node.restart((id, &body))?;
        node.finish("y", HOUR + 100_000)?;
        node.snapshot(HOUR + 170_000)?;
        assert!(node.state.sweep(HOUR + 180_000, 10).is_some());
        // The earliest removal is before theirs, so that they are not
        // skipped for being below it.
        node.finish("w", HOUR + 50_000)?;
        let (id, body) = node.snapshot(HOUR + 190_000)?;
        assert_eq!(node.state.gone_count(), 2, "x and y left");
        let restored = node.restart((id, &body))?;
        assert_eq!(restored.ids(), names(&["w", "z"]), "neither x nor y");
        assert_eq!(restored.state.gone_count(), 2);
        Ok(())
    }
}
