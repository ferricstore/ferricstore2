//! What a shard does with a Flow of its own that is erased from the packs.

#[cfg(test)]
mod suite {
    use std::time::Duration;

    use wf_application::commands::flow::archive::erase::OnNode;
    use wf_application::commands::flow::archive::read::Span;
    use wf_application::commands::flow::record::FromPack;
    use wf_application::commands::flow::{Term, keys};
    use wf_application::commands::queue::ServiceError;
    use wf_consensus::group::ARCHIVE;

    use super::super::super::super::export::tests::suite::{parts_of, shard};
    use super::super::super::super::{ShardState, flow_key};
    use super::super::super::about;
    use super::super::super::body::tests::suite::{TestResult, image, part, run};
    use super::super::super::restore::tests::suite::{finish, packed, restore, told};
    use crate::supervision::shard::Part;
    use crate::supervision::shard::command::Logged;

    const EVER: Span = Span {
        from: 0,
        to: u64::MAX,
    };

    fn erase(
        state: &mut ShardState,
        finished: Span,
    ) -> Result<(Option<OnNode>, Option<Logged>), ServiceError> {
        state.erase_here(&(part(), b"a".to_vec()), finished)
    }

    /// The pack that Flow `a` says it is from, and whether it is still as it was
    /// then.
    fn from(state: &ShardState) -> TestResult<Option<(Vec<u8>, bool)>> {
        let about = about(&image(state, "a")?.1).ok_or("no Flow")?;
        let from = about.from_pack;
        Ok(from.map(|FromPack { pack, version }| (pack, version == about.version)))
    }

    /// It is as one that came back from a pack that is none: the archiver lets
    /// it go without one.
    #[test]
    fn a_finished_flow_is_marked_and_stays_as_it_is() -> TestResult {
        // The log takes one whose maps hold much as what changed of it.
        for much in [0, 2] {
            marked_and_stays(much)?;
        }
        Ok(())
    }

    fn marked_and_stays(much: usize) -> TestResult {
        let mut state = shard()?;
        let values = ["one", "two"].iter().take(much);
        let values = values.map(|name| (name.as_bytes().to_vec(), Term::text(&"x".repeat(1_000))));
        let more = [
            ("payload", Term::text("what it is about")),
            ("retention_ttl_ms", Term::Int(500)),
            ("values", Term::Map(values.collect())),
        ];
        finish(&mut state, "a", &more)?;
        assert_eq!(from(&state)?, None);
        let before = told(&mut state)?;
        let (here, logged) = erase(&mut state, EVER)?;
        assert_eq!(here, Some(OnNode::Finished));
        let logged = logged.ok_or("not logged")?;
        assert_eq!(state.stored_level(), ARCHIVE);
        // Once more changes nothing.
        assert_eq!(erase(&mut state, EVER)?, (Some(OnNode::Finished), None));

        let mut follower = shard()?;
        finish(&mut follower, "a", &more)?;
        follower.apply(&logged)?;
        let mut parts = parts_of(&mut state)?;
        parts.push(Part::Commit);
        let (mut new, mut parts) = (shard()?, parts.into_iter());
        new.install_from(&mut || parts.next()).ok_or("no install")?;
        for state in [&mut state, &mut follower, &mut new] {
            assert_eq!(told(state)?, before);
            assert_eq!(from(state)?, Some((Vec::new(), true)));
            assert_eq!(state.sweep(1_499, 10), None);
        }
        // Something is done to it: it is another one, which is archived.
        let signal = [
            ("id", Term::text("a")),
            ("partition_key", Term::text("p")),
            ("signal", Term::text("seen")),
        ];
        run(&mut state, "FLOW.SIGNAL", &signal)?;
        assert_eq!(from(&state)?, Some((Vec::new(), false)));
        for state in [&mut follower, &mut new] {
            assert!(state.sweep(1_500, 10).is_some());
        }
        Ok(())
    }

    /// What was erased does not come back from the pack it is no longer in.
    #[test]
    fn one_that_came_back_is_from_no_pack_any_more() -> TestResult {
        let mut state = shard()?;
        finish(&mut state, "a", &[])?;
        let body = packed(&mut state, "a")?;
        let mut state = shard()?;
        restore(&mut state, &body, None)?;
        assert!(from(&state)?.is_some_and(|(pack, same)| same && !pack.is_empty()));
        assert!(erase(&mut state, EVER)?.1.is_some());
        assert_eq!(from(&state)?, Some((Vec::new(), true)));
        Ok(())
    }

    /// It was on its way to disk as it was before, and that image has no mark.
    #[test]
    fn a_mark_is_not_lost_to_an_image_that_was_written_meanwhile() -> TestResult {
        let mut other = shard()?;
        finish(&mut other, "a", &[])?;
        let body = packed(&mut other, "a")?;
        for came_back in [false, true] {
            let mut state = shard()?;
            if came_back {
                restore(&mut state, &body, None)?;
            } else {
                finish(&mut state, "a", &[])?;
            }
            state.cool();
            assert!(erase(&mut state, EVER)?.1.is_some());
            // Its first image is there, then the one with the mark.
            for _ in 0..2 {
                state.settle_cold(Duration::from_secs(20));
                state.cool();
            }
            let key = flow_key(part(), b"a".to_vec());
            assert!(state.records.stub(&key).is_some(), "{came_back}");
            state.warm(&key)?;
            let entry = state.hot(&key).ok_or("no Flow")?;
            let from = entry.meta.as_ref().and_then(|meta| meta.from_pack.clone());
            let version = entry.record.version();
            let none = FromPack {
                pack: Vec::new(),
                version,
            };
            assert_eq!(from.as_deref(), Some(&none), "{came_back}");
        }
        Ok(())
    }

    #[test]
    fn one_that_runs_is_told_and_left_alone() -> TestResult {
        let mut state = shard()?;
        assert_eq!(erase(&mut state, EVER)?, (None, None));
        let create = [
            ("id", Term::text("a")),
            ("type", Term::text("order")),
            ("state", Term::text("work")),
            ("partition_key", Term::text("p")),
        ];
        run(&mut state, "FLOW.CREATE", &create)?;
        for finished in [EVER, Span { from: 1, to: 2 }] {
            assert_eq!(erase(&mut state, finished)?, (Some(OnNode::Running), None));
        }
        Ok(())
    }

    /// It finished at 1,000.
    #[test]
    fn one_that_finished_at_another_time_is_not_meant() -> TestResult {
        let mut state = shard()?;
        finish(&mut state, "a", &[])?;
        for (from, to) in [(0, 999), (1_001, u64::MAX)] {
            assert_eq!(erase(&mut state, Span { from, to })?, (None, None));
        }
        let at = Span {
            from: 1_000,
            to: 1_000,
        };
        assert_eq!(erase(&mut state, at)?.0, Some(OnNode::Finished));
        Ok(())
    }

    /// Its own values are in it, and others that refer to them read them on.
    #[test]
    fn a_value_that_others_refer_to_stays() -> TestResult {
        let mut state = shard()?;
        finish(&mut state, "a", &[("payload", Term::text("a map"))])?;
        let reference = keys::value_ref(&part(), 'p', b"a", 1);
        let refs = Term::Map(vec![(b"map".to_vec(), Term::Bin(reference.clone()))]);
        finish(&mut state, "b", &[("value_refs", refs)])?;
        erase(&mut state, EVER)?;
        let values = state
            .values_of(1_000, vec![reference])
            .map_err(|_| "unread")?;
        assert_eq!(values.len(), 1);
        Ok(())
    }
}
