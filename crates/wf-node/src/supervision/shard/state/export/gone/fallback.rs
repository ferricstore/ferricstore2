//! When an export writes every finished Flow again and names no part written
//! before. When a Flow is scheduled behind a removal pruned from `gone` (a
//! clock that went back, a shorter retention): a part may still hold that
//! stub, and no snapshot would skip it (ADR-022). And while a shard leads, and
//! at its first export once it follows: its member may have adopted a
//! follower's snapshot, which names none of its parts (ADR-046).

#[cfg(test)]
mod cases {
    use super::super::super::tests::suite::shard;
    use super::super::suite::{forget, list};
    use crate::supervision::shard::state::ShardState;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    /// A leader that pruned, the stubs it exported before held by part 7
    /// (hour 0), and one more stub scheduled at `behind` after.
    fn pruned_after_export(behind: u64) -> TestResult<ShardState> {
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

    /// A follower whose export pruned the stubs that left (removals
    /// 4,000,000 to 4,000,002, held by part 7 of hour 1) below its earliest
    /// scheduled removal, and one more stub scheduled at `behind` after.
    fn pruned_by_export(behind: u64) -> TestResult<ShardState> {
        let mut state = shard()?;
        state.list_stubs();
        let early = list(&mut state, "early", (3, 4_000_000));
        state.exported_part(1, Some(7), &[]);
        forget(&mut state, &early);
        list(&mut state, "later", (1, 6_000_000));
        let (_, named, _) = state.export_stubs().ok_or("an export")?;
        assert_eq!(named, vec![7], "the part is named, its stubs pruned");
        list(&mut state, "behind", (1, behind));
        Ok(state)
    }

    /// A Flow scheduled behind what an expiry pruned (a clock that went
    /// back, a client's time) may leave a stub that left unnamed though a
    /// part still holds it: the next export writes every finished Flow
    /// again, and names no part written before.
    #[test]
    fn an_export_below_what_an_expiry_pruned_writes_every_finished_flow_again() -> TestResult {
        let mut state = pruned_after_export(1_000_102)?;
        let (_, named, hours) = state.export_stubs().ok_or("an export")?;
        assert!(named.is_empty(), "part 7 holds the stubs that were pruned");
        let written: usize = hours.iter().map(|(_, stubs)| stubs.len()).sum();
        assert_eq!(written, 2, "the two finished Flows are written again");
        Ok(())
    }

    /// A shard that led writes every finished Flow again, above what an
    /// expiry pruned too (ADR-046): each export while it leads does (one may
    /// reach it as its member is promoted or demoted), and so does its
    /// first export once it follows, as its member may have adopted a
    /// follower's snapshot meanwhile; the next names what that one wrote.
    #[test]
    fn a_shard_that_led_writes_every_finished_flow_again_until_its_first_export_following()
    -> TestResult {
        let mut state = pruned_after_export(3_000_000)?;
        let (_, named, hours) = state.export_stubs().ok_or("an export")?;
        assert_eq!(named, Vec::<u64>::new(), "an export while it leads");
        let written: usize = hours.iter().map(|(_, stubs)| stubs.len()).sum();
        assert_eq!(written, 2, "the two finished Flows are written again");
        state.exported_part(0, Some(8), &[]);
        state.go_quiet();
        let (_, named, hours) = state.export_stubs().ok_or("an export")?;
        assert_eq!(named, Vec::<u64>::new(), "its first export following");
        let written: usize = hours.iter().map(|(_, stubs)| stubs.len()).sum();
        assert_eq!(written, 2, "the two finished Flows are written again");
        state.exported_part(0, Some(9), &[]);
        let (_, named, _) = state.export_stubs().ok_or("an export")?;
        assert_eq!(named, vec![9], "the export after it");
        Ok(())
    }

    /// An export prunes by the earliest scheduled removal too: a Flow
    /// scheduled below it later leaves the stubs it pruned unnamed though a
    /// part holds them, on a follower as well as a leader.
    #[test]
    fn an_export_below_what_an_earlier_export_pruned_writes_every_finished_flow_again() -> TestResult
    {
        let mut state = pruned_by_export(3_999_000)?;
        let (_, named, hours) = state.export_stubs().ok_or("an export")?;
        assert!(named.is_empty(), "part 7 holds the stubs that were pruned");
        let written: usize = hours.iter().map(|(_, stubs)| stubs.len()).sum();
        assert_eq!(written, 2, "the two finished Flows are written again");
        Ok(())
    }

    /// An export above what an earlier export pruned names its parts again.
    #[test]
    fn an_export_above_what_an_earlier_export_pruned_names_its_parts_again() -> TestResult {
        let mut state = pruned_by_export(5_000_000)?;
        let (_, named, _) = state.export_stubs().ok_or("an export")?;
        assert_eq!(named, vec![7]);
        Ok(())
    }

    /// The fallback is exact: an export at the first removal after the
    /// highest one pruned names its parts, one at it does not.
    #[test]
    fn the_fallback_fires_at_the_highest_removal_pruned_and_not_after() -> TestResult {
        // The stubs pruned left with removals 4_000_000..=4_000_002.
        let mut after = pruned_by_export(4_000_003)?;
        let (_, named, _) = after.export_stubs().ok_or("an export")?;
        assert_eq!(named, vec![7], "nothing pruned is at or after 4_000_003");
        let mut at = pruned_by_export(4_000_002)?;
        let (_, named, _) = at.export_stubs().ok_or("an export")?;
        assert!(named.is_empty(), "a stub pruned has removal 4_000_002");
        Ok(())
    }

    /// An export on a shard that does not lead any more (production exports
    /// only there) still rewrites.
    #[test]
    fn an_export_on_a_shard_that_stopped_leading_still_rewrites() -> TestResult {
        let mut state = pruned_after_export(1_000_102)?;
        state.go_quiet();
        let (_, named, _) = state.export_stubs().ok_or("an export")?;
        assert_eq!(named, Vec::<u64>::new());
        Ok(())
    }

    /// The rewrite happens once: what it wrote is named by the next export.
    #[test]
    fn the_export_after_a_rewrite_names_the_parts_the_rewrite_wrote() -> TestResult {
        let mut state = pruned_by_export(3_999_000)?;
        let (_, named, _) = state.export_stubs().ok_or("an export")?;
        assert_eq!(named, Vec::<u64>::new());
        state.exported_part(1, Some(8), &[]);
        let (_, named, _) = state.export_stubs().ok_or("an export")?;
        assert_eq!(named, vec![8]);
        Ok(())
    }
}
