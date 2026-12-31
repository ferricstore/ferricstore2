//! The registry of packs: which changes it takes, that every member sees the
//! same, and that no older release is given a record it cannot read.

#[cfg(test)]
mod suite {
    use std::sync::Arc;

    use wf_application::commands::flow::archive::pack::{Pack, Stored};
    use wf_application::commands::flow::governance::Kind;
    use wf_application::commands::flow::policy::{FlowPolicy, Installed};
    use wf_application::commands::queue::ServiceError;
    use wf_consensus::group::{ARCHIVE, OLDEST};

    use super::super::super::export::tests::suite::{parts_of, shard};
    use super::super::{PackChange, ShardState};
    use crate::supervision::packs::Packs;
    use crate::supervision::shard::Part;
    use crate::supervision::shard::command::Logged;
    use crate::supervision::shard::level::Active;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    const A: &str = "0192e1a0-1234-7fff-bfff-ffffffffffff";
    const B: &str = "0192e1a0-5678-7fff-bfff-ffffffffffff";

    fn member() -> TestResult<(ShardState, Arc<Packs>)> {
        let mut state = shard()?;
        let packs = Arc::new(Packs::default());
        state.keep_packs(Arc::clone(&packs));
        Ok((state, packs))
    }

    fn begin(name: &str) -> PackChange {
        PackChange::Begin {
            name: name.to_owned(),
            class: "audit".to_owned(),
            at: 7_000,
        }
    }

    fn stored() -> Stored {
        Stored {
            flows: 3,
            data_bytes: 100,
            ..Stored::default()
        }
    }

    fn store(name: &str) -> PackChange {
        PackChange::Store {
            name: name.to_owned(),
            stored: stored(),
        }
    }

    fn forget(name: &str) -> PackChange {
        PackChange::Forget {
            name: name.to_owned(),
        }
    }

    fn says(refused: (Result<(), ServiceError>, Option<Logged>)) -> String {
        match refused {
            (Err(error), None) => error.to_string(),
            other => format!("not refused: {other:?}"),
        }
    }

    #[test]
    fn a_pack_is_begun_then_stored_and_every_member_sees_it() -> TestResult {
        let (mut leader, seen) = member()?;
        let (mut other, followed) = member()?;
        let mut logs = Vec::new();
        for change in [begin(A), begin(B), store(A)] {
            let (reply, logged) = leader.change_pack(change);
            reply?;
            logs.push(logged.ok_or("not logged")?);
        }
        let begun = Pack::begin("audit", 7_000);
        assert_eq!(seen.begun(), [(B.to_owned(), Arc::new(begun))]);
        let totals = seen.totals();
        let audit = totals.get("audit").ok_or("no class")?;
        assert_eq!((audit.packs, audit.begun, audit.flows), (1, 1, 3));

        for logged in &logs {
            other.apply(logged)?;
        }
        assert_eq!(
            (followed.begun(), followed.totals()),
            (seen.begun(), totals)
        );
        // A view that comes later starts from what is stored.
        let again = Arc::new(Packs::default());
        other.keep_packs(Arc::clone(&again));
        assert_eq!(
            (again.begun(), again.totals()),
            (seen.begun(), seen.totals())
        );

        let (reply, logged) = leader.change_pack(forget(B));
        reply?;
        other.apply(&logged.ok_or("not logged")?)?;
        for packs in [&seen, &again] {
            assert_eq!(packs.begun(), []);
        }
        Ok(())
    }

    #[test]
    fn a_member_that_takes_over_the_shard_of_another_shows_its_packs() -> TestResult {
        let (mut leader, seen) = member()?;
        for change in [begin(A), begin(B), store(A)] {
            leader.change_pack(change).0?;
        }
        let policy = FlowPolicy {
            archive: Some("audit".to_owned()),
            ..FlowPolicy::default()
        };
        let installed = Installed::new(b"t".to_vec(), 1, policy)?;
        leader.install_policy(Arc::new(installed));
        let mut parts = parts_of(&mut leader)?;
        parts.push(Part::Commit);

        let (mut behind, shown) = member()?;
        behind
            .change_pack(begin("0192e1a0-0000-7fff-bfff-ffffffffffff"))
            .0?;
        // Until all of it is there, the view is as it was.
        let mut some = parts.iter().take(1).map(copied);
        assert_eq!(behind.install_from(&mut || some.next()), None);
        assert_eq!((shown.begun().len(), shown.wanted()), (1, false));
        let mut all = parts.iter().map(copied);
        assert_eq!(behind.install_from(&mut || all.next()), Some(()));
        assert_eq!(
            (shown.begun(), shown.totals()),
            (seen.begun(), seen.totals())
        );
        assert!(shown.wanted());
        // And it goes on from there.
        behind.change_pack(store(B)).0?;
        assert_eq!(shown.begun(), []);
        Ok(())
    }

    fn copied(part: &Part) -> Part {
        match part {
            Part::Block(bytes) => Part::Block(bytes.clone()),
            Part::Commit => Part::Commit,
        }
    }

    #[test]
    fn a_change_that_does_not_fit_what_there_is_is_refused() -> TestResult {
        let (mut state, seen) = member()?;
        // A new leader deleted what there was of it.
        let gone = format!("ERR the archive has no pack {A} that was begun");
        assert_eq!(says(state.change_pack(store(A))), gone);
        state.change_pack(begin(A)).0?;
        assert_eq!(
            says(state.change_pack(begin(A))),
            format!("ERR the archive has a pack {A} already")
        );
        state.change_pack(store(A)).0?;
        assert_eq!(says(state.change_pack(store(A))), gone);
        // The Flows in it may be nowhere else.
        assert_eq!(says(state.change_pack(forget(A))), gone);
        assert_eq!(seen.totals().get("audit").map(|audit| audit.packs), Some(1));
        Ok(())
    }

    #[test]
    fn a_group_begins_no_pack_before_every_member_reads_it() -> TestResult {
        let (mut state, seen) = member()?;
        state.share_level(Active::grouped());
        assert_eq!(
            says(state.change_pack(begin(A))),
            format!(
                "ERR a pack of the archive needs format level {ARCHIVE} and this group writes \
                 level {OLDEST}; once every member runs this release, send CLUSTER.UPGRADE FINALIZE"
            )
        );
        assert_eq!(seen.begun(), []);
        Ok(())
    }

    #[test]
    fn a_node_of_its_own_says_the_level_in_its_log_and_its_snapshot() -> TestResult {
        let (mut state, _) = member()?;
        state.change_pack(begin(A)).0?;
        assert_eq!(state.take_level_note(), Some(Logged::Level(ARCHIVE)));
        assert_eq!(state.stored_level(), ARCHIVE);
        let record = state.governance_records().next();
        let (kind, name, value) = record.ok_or("no record")?;
        assert_eq!((kind, name), (Kind::Pack.tag(), A.as_bytes()));
        let mut again = shard()?;
        again.restore_governance(kind, name, Some(value.to_vec()))?;
        again.keep_packs(Arc::default());
        assert_eq!(again.stored_level(), ARCHIVE);
        Ok(())
    }

    #[test]
    fn the_view_tells_whether_a_type_has_a_class() -> TestResult {
        let (mut state, seen) = member()?;
        assert!(!seen.wanted());
        for (generation, class) in [(1, Some("audit")), (2, None)] {
            let policy = FlowPolicy {
                archive: class.map(str::to_owned),
                ..FlowPolicy::default()
            };
            let installed = Installed::new(b"t".to_vec(), generation, policy)?;
            state.install_policy(Arc::new(installed));
            assert_eq!(seen.wanted(), class.is_some());
            let again = Arc::new(Packs::default());
            state.keep_packs(Arc::clone(&again));
            assert_eq!(again.wanted(), class.is_some());
            state.keep_packs(Arc::clone(&seen));
        }
        Ok(())
    }
}
