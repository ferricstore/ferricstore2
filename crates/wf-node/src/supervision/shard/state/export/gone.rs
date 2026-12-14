//! The stubs that left a listed snapshot (`Listed::gone`), and what an
//! expiry prunes of them: a leader takes no capture, so its expiries are
//! the only thing that does.

#[cfg(test)]
mod suite {
    use super::super::tests::suite::{shard, stub_image};
    use super::super::{ShardState, flow_key};
    use crate::supervision::shard::command::Logged;
    use crate::supervision::shard::state::Parts;

    /// `count` listed stubs `<prefix>-nnnn` removed at `first`, `first + 1`,
    /// and so on, as the keys of their Flows.
    fn list(state: &mut ShardState, prefix: &str, (count, first): (u64, u64)) -> Vec<Parts> {
        let mut keys = Vec::new();
        for n in 0..count {
            let mut image = stub_image(1, n.saturating_mul(100));
            image.id = format!("{prefix}-{n:04}").into_bytes();
            image.removal = first.saturating_add(n);
            keys.push((image.partition.clone(), image.id.clone()));
            assert!(state.restore_stub(image).is_some());
        }
        keys
    }

    /// Takes the Flows out of their slots to change them, as a rewind or a
    /// replacement does: their images are not on disk, so nothing loads, and
    /// the stubs are forgotten all the same.
    fn forget(state: &mut ShardState, keys: &[Parts]) {
        for (partition, id) in keys {
            let key = flow_key(partition.clone(), id.clone());
            assert!(state.take_slot_with_id(&key).is_none());
        }
    }

    /// A shard that leads takes no snapshot of its own, and a capture is the
    /// only thing that drains the stubs that left (`gone`): a follower that
    /// became leader would hold 32 bytes for each stub it expired for as long
    /// as it led. Expiry prunes them, as a capture does.
    #[test]
    fn the_stubs_a_leader_expires_do_not_pile_up_in_gone() -> Result<(), Box<dyn std::error::Error>>
    {
        let mut state = shard()?;
        state.list_stubs();
        list(&mut state, "done", (1_000, 100));
        state.lead();
        assert!(state.sweep(10_000, 1_000).is_some());
        assert_eq!(state.records.stubs().count(), 0);
        assert_eq!(state.gone_count(), 0, "1000 expired stubs are still named");
        Ok(())
    }

    /// A stub removed early (a Flow rewound or replaced) has a removal still
    /// ahead, and a Flow finishing later may be scheduled before it: until
    /// that removal has passed, its stub file may still name it, so it stays
    /// named however many stubs expire meanwhile, and whatever is scheduled.
    #[test]
    fn a_stub_removed_early_stays_named_until_its_removal_has_passed()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut state = shard()?;
        state.list_stubs();
        let early = list(&mut state, "early", (300, 1_000_000));
        // Still scheduled, after the removals of the stubs forgotten.
        list(&mut state, "later", (1, 5_000_000));
        forget(&mut state, &early);
        assert_eq!(state.gone_count(), 300);
        list(&mut state, "due", (1, 200));
        state.lead();
        assert!(state.sweep(500, 10).is_some());
        assert_eq!(state.gone_count(), 300, "only the stub that expired went");
        Ok(())
    }

    /// Stubs due and not yet removed bound the pruning too: what leaves
    /// goes only when its removal is before every scheduled one.
    #[test]
    fn a_due_stub_left_scheduled_keeps_the_removals_from_its_own_on_named()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut state = shard()?;
        state.list_stubs();
        let early = list(&mut state, "early", (300, 400));
        forget(&mut state, &early);
        list(&mut state, "due", (2, 250));
        state.lead();
        // One due stub leaves, the other (removal 251) stays scheduled.
        assert!(state.sweep(100_000, 1).is_some());
        assert_eq!(state.gone_count(), 300, "the stub that expired went");
        Ok(())
    }

    /// A replayed expiry prunes nothing by the `now` it carries: a cleanup
    /// logs the request's, which may be a client's, ahead of the clock, and a
    /// follower drains `gone` with its own exports.
    #[test]
    fn a_replayed_expiry_does_not_prune_by_the_now_it_carries()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut state = shard()?;
        state.list_stubs();
        let early = list(&mut state, "early", (300, 1_000_000));
        forget(&mut state, &early);
        let keys = list(&mut state, "due", (1, 200));
        state.lead();
        state.apply(&Logged::Expire {
            now: u64::MAX,
            keys,
        })?;
        assert_eq!(state.records.stubs().count(), 0);
        assert_eq!(state.gone_count(), 301, "the stubs that left stay named");
        Ok(())
    }

    /// A cleanup asked for a time ahead of the clock (a client's own clock)
    /// prunes by the clock: the stubs forgotten early stay named.
    #[test]
    fn a_cleanup_with_a_time_ahead_of_the_clock_prunes_by_the_clock()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut state = shard()?;
        state.list_stubs();
        let early = list(&mut state, "early", (300, 1_000_000));
        forget(&mut state, &early);
        list(&mut state, "due", (1, 200));
        state.lead();
        let (_, logged) = state.cleanup(1_000, u64::MAX, 10);
        assert_eq!(state.records.stubs().count(), 0);
        // The record keeps the request's time, as it always did.
        assert!(
            logged
                .iter()
                .any(|c| matches!(c, Logged::Expire { now: u64::MAX, .. }))
        );
        assert_eq!(state.gone_count(), 300, "only the stub that expired went");
        Ok(())
    }

    /// A cleanup asked for a time behind the clock prunes by that time, the
    /// smaller: a stub removed after it has not left for good.
    #[test]
    fn a_cleanup_with_a_time_behind_the_clock_prunes_by_that_time()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut state = shard()?;
        state.list_stubs();
        let early = list(&mut state, "early", (300, 1_000_000));
        forget(&mut state, &early);
        list(&mut state, "due", (1, 200));
        state.lead();
        let (_, logged) = state.cleanup(u64::MAX, 1_000, 10);
        assert!(
            logged
                .iter()
                .any(|c| matches!(c, Logged::Expire { now: 1_000, .. }))
        );
        assert_eq!(state.gone_count(), 300, "only the stub that expired went");
        Ok(())
    }

    /// What pruning could not drop is not pruned again at every expiry: the next
    /// pruning waits for twice as many entries as the last one kept.
    #[test]
    fn an_expiry_prunes_again_only_after_the_stubs_named_have_doubled()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut state = shard()?;
        state.list_stubs();
        let early = list(&mut state, "early", (300, 1_000_000));
        forget(&mut state, &early);
        list(&mut state, "first", (1, 200));
        state.lead();
        assert!(state.sweep(500, 10).is_some());
        assert_eq!(state.gone_count(), 300, "pruned: 301 reached the floor");
        list(&mut state, "second", (1, 300));
        assert!(state.sweep(500, 10).is_some());
        assert_eq!(state.gone_count(), 301, "not pruned again before 600");
        Ok(())
    }

    /// Only a leader prunes: a shard that follows, or serves on its own
    /// (ADR-021), drains `gone` with its captures or exports and an expiry leaves
    /// it be.
    #[test]
    fn a_shard_that_does_not_lead_prunes_nothing_as_stubs_expire()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut single = shard()?;
        single.list_stubs();
        list(&mut single, "done", (1_000, 100));
        assert!(single.sweep(10_000, 1_000).is_some());
        assert_eq!(single.gone_count(), 1_000, "a shard on its own");
        let mut follower = shard()?;
        follower.list_stubs();
        list(&mut follower, "done", (1_000, 100));
        follower.lead();
        follower.go_quiet();
        assert!(follower.sweep(10_000, 1_000).is_some());
        assert_eq!(follower.gone_count(), 1_000, "a leader that stopped");
        Ok(())
    }

    /// A few stubs that left are not worth a pass over them at every
    /// expiry: pruning waits for 256 entries, the stubs that expired
    /// included.
    #[test]
    fn pruning_waits_for_the_floor() -> Result<(), Box<dyn std::error::Error>> {
        // 255 entries are left alone, 256 are pruned of the 2 that expired.
        for (forgotten, left) in [(253, 255), (254, 254)] {
            let mut state = shard()?;
            state.list_stubs();
            let early = list(&mut state, "early", (forgotten, 1_000_000));
            forget(&mut state, &early);
            list(&mut state, "due", (2, 200));
            state.lead();
            assert!(state.sweep(500, 10).is_some());
            assert_eq!(state.gone_count(), left, "{forgotten} forgotten");
        }
        Ok(())
    }

    /// A leader that pruned, the stubs it exported before held by part 7 (hour
    /// 0), and one more stub scheduled at `behind` after.
    fn pruned_after_export(behind: u64) -> Result<ShardState, Box<dyn std::error::Error>> {
        let mut state = shard()?;
        state.list_stubs();
        let early = list(&mut state, "early", (300, 1_000_000));
        state.exported_part(0, Some(7), &[]);
        forget(&mut state, &early);
        list(&mut state, "later", (1, 5_000_000));
        list(&mut state, "due", (1, 200));
        state.lead();
        assert!(state.sweep(2_000_000, 10).is_some());
        assert_eq!(state.gone_count(), 0, "the stubs that left are pruned");
        list(&mut state, "behind", (1, behind));
        Ok(state)
    }

    /// A Flow scheduled behind what an expiry pruned (a clock that went
    /// back, a client's time) may leave a stub that left unnamed though a
    /// part still holds it: the next export writes every finished Flow
    /// again, and names no part written before.
    #[test]
    fn an_export_below_what_an_expiry_pruned_writes_every_finished_flow_again()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut state = pruned_after_export(1_000_102)?;
        let (_, named, hours) = state.export_stubs().ok_or("an export")?;
        assert!(named.is_empty(), "part 7 holds the stubs that were pruned");
        let written: usize = hours.iter().map(|(_, stubs)| stubs.len()).sum();
        assert_eq!(written, 2, "the two finished Flows are written again");
        Ok(())
    }

    /// An export above what an expiry pruned names the parts it did before.
    #[test]
    fn an_export_above_what_an_expiry_pruned_names_its_parts_again()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut state = pruned_after_export(3_000_000)?;
        let (_, named, hours) = state.export_stubs().ok_or("an export")?;
        assert_eq!(named, vec![7]);
        assert!(
            hours.is_empty(),
            "both finished Flows are in parts or listed"
        );
        Ok(())
    }

    /// An export prunes by the earliest scheduled removal too: a Flow
    /// scheduled below it later leaves the stubs it pruned unnamed though a
    /// part holds them, on a follower as well as a leader.
    #[test]
    fn an_export_below_what_an_earlier_export_pruned_writes_every_finished_flow_again()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut state = shard()?;
        state.list_stubs();
        let early = list(&mut state, "early", (3, 4_000_000));
        // Hour 1 holds them, in part 7.
        state.exported_part(1, Some(7), &[]);
        forget(&mut state, &early);
        list(&mut state, "later", (1, 6_000_000));
        let (_, named, _) = state.export_stubs().ok_or("an export")?;
        assert_eq!(named, vec![7], "the part is named, its stubs pruned");
        list(&mut state, "behind", (1, 3_999_000));
        let (_, named, hours) = state.export_stubs().ok_or("an export")?;
        assert!(named.is_empty(), "part 7 holds the stubs that were pruned");
        let written: usize = hours.iter().map(|(_, stubs)| stubs.len()).sum();
        assert_eq!(written, 2, "the two finished Flows are written again");
        Ok(())
    }

    /// The fallback is exact: an export at the first removal after the
    /// highest one pruned names its parts, one at it does not.
    #[test]
    fn the_fallback_fires_at_the_highest_removal_pruned_and_not_after()
    -> Result<(), Box<dyn std::error::Error>> {
        // The stubs pruned left with removals 200 and 1_000_000..=1_000_299.
        let mut after = pruned_after_export(1_000_300)?;
        let (_, named, _) = after.export_stubs().ok_or("an export")?;
        assert_eq!(named, vec![7], "nothing pruned is at or after 1_000_300");
        let mut at = pruned_after_export(1_000_299)?;
        let (_, named, _) = at.export_stubs().ok_or("an export")?;
        assert!(named.is_empty(), "a stub pruned has removal 1_000_299");
        Ok(())
    }

    /// An export on a shard that does not lead any more (production exports
    /// only there) still rewrites.
    #[test]
    fn an_export_on_a_shard_that_stopped_leading_still_rewrites()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut state = pruned_after_export(1_000_102)?;
        state.go_quiet();
        let (_, named, _) = state.export_stubs().ok_or("an export")?;
        assert_eq!(named, Vec::<u64>::new());
        Ok(())
    }

    /// The rewrite happens once: what it wrote is named by the next export.
    #[test]
    fn the_export_after_a_rewrite_names_the_parts_the_rewrite_wrote()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut state = pruned_after_export(1_000_102)?;
        let (_, named, _) = state.export_stubs().ok_or("an export")?;
        assert_eq!(named, Vec::<u64>::new());
        state.exported_part(0, Some(8), &[]);
        let (_, named, _) = state.export_stubs().ok_or("an export")?;
        assert_eq!(named, vec![8]);
        Ok(())
    }
}
