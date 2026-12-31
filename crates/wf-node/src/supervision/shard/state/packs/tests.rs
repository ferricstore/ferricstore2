//! The registry of packs: which changes it takes, that every member sees the
//! same, and that no older release is given a record it cannot read.

#[cfg(test)]
mod suite {
    use std::sync::Arc;

    use wf_application::commands::flow::archive::pack::{Pack, Stored};
    use wf_application::commands::flow::governance::Kind;
    use wf_application::commands::flow::policy::{FlowPolicy, Installed};
    use wf_application::commands::flow::{FlowCommand, Term, parse};
    use wf_application::commands::queue::ServiceError;
    use wf_consensus::group::{ARCHIVE, OLDEST};

    use super::super::super::PolicyCommand;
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

    fn give_up(name: &str) -> PackChange {
        PackChange::GiveUp {
            name: name.to_owned(),
        }
    }

    /// The pack `name` written again, as the one before it in order.
    const A2: &str = "0192e1a0-1234-7fff-bfff-fffffffffff0";

    fn replace(old: &str, by: Option<&str>) -> PackChange {
        PackChange::Replace {
            old: old.to_owned(),
            by: by.map(|name| {
                (
                    name.to_owned(),
                    Stored {
                        flows: 2,
                        ..stored()
                    },
                )
            }),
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

        for change in [give_up(B), forget(B)] {
            let (reply, logged) = leader.change_pack(change);
            reply?;
            other.apply(&logged.ok_or("not logged")?)?;
        }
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
        assert_eq!(says(state.change_pack(give_up(A))), gone);
        assert_eq!(
            says(state.change_pack(forget(A))),
            format!("ERR the archive has no pack {A} that was given up")
        );
        assert_eq!(seen.totals().get("audit").map(|audit| audit.packs), Some(1));
        Ok(())
    }

    /// A pack is written again without a Flow (decision 16): one record says
    /// that the new one is there and the old one is not.
    #[test]
    fn a_pack_is_replaced_by_another_in_one_record() -> TestResult {
        let (mut leader, seen) = member()?;
        let (mut other, followed) = member()?;
        for change in [begin(A), store(A), begin(B), store(B), begin(A2)] {
            let (reply, logged) = leader.change_pack(change);
            reply?;
            other.apply(&logged.ok_or("not logged")?)?;
        }
        let (reply, logged) = leader.change_pack(replace(A, Some(A2)));
        reply?;
        other.apply(&logged.ok_or("not logged")?)?;
        for packs in [&seen, &followed] {
            let names = packs.stored(|_, _| true).into_iter();
            assert_eq!(names.map(|(name, _)| name).collect::<Vec<_>>(), [B, A2]);
            let left = packs.begun();
            let left: Vec<_> = left
                .iter()
                .map(|(name, pack)| (name.as_str(), pack.given_up))
                .collect();
            assert_eq!(left, [(A, true)]);
            let audit = packs.totals().get("audit").copied().ok_or("no class")?;
            assert_eq!((audit.packs, audit.begun, audit.flows), (2, 1, 5));
        }
        // What is left of the old one goes as of any that is given up.
        leader.change_pack(forget(A)).0?;
        assert_eq!(seen.begun(), []);
        // One that had nothing else has no other in its place.
        leader.change_pack(replace(B, None)).0?;
        assert_eq!(seen.stored(|_, _| true).len(), 1);
        assert_eq!(seen.begun().len(), 1);
        Ok(())
    }

    #[test]
    fn a_pack_is_replaced_only_by_one_that_was_begun() -> TestResult {
        let (mut state, seen) = member()?;
        for change in [begin(A), begin(A2)] {
            state.change_pack(change).0?;
        }
        let no = |name: &str, stands: &str| {
            format!("ERR the archive has no pack {name} that was {stands}")
        };
        assert_eq!(
            says(state.change_pack(replace(A, Some(A2)))),
            no(A, "stored")
        );
        assert_eq!(says(state.change_pack(replace(A, None))), no(A, "stored"));
        state.change_pack(store(A)).0?;
        // Another leader gave it up meanwhile.
        state.change_pack(give_up(A2)).0?;
        assert_eq!(
            says(state.change_pack(replace(A, Some(A2)))),
            no(A2, "begun")
        );
        assert_eq!(says(state.change_pack(replace(A, Some(B)))), no(B, "begun"));
        assert_eq!(seen.totals().get("audit").map(|audit| audit.packs), Some(1));
        Ok(())
    }

    /// Its objects are deleted next, and whoever began it may still be at it: a
    /// member that led before and leads again.
    #[test]
    fn a_pack_that_was_given_up_is_never_stored() -> TestResult {
        let (mut state, seen) = member()?;
        state.change_pack(begin(A)).0?;
        // Its objects may be there until it is given up.
        let gone = format!("ERR the archive has no pack {A} that was given up");
        assert_eq!(says(state.change_pack(forget(A))), gone);
        state.change_pack(give_up(A)).0?;
        assert_eq!(
            says(state.change_pack(store(A))),
            format!("ERR the archive has no pack {A} that was begun")
        );
        // A leader that ended before it was done with it does so once more.
        state.change_pack(give_up(A)).0?;
        assert_eq!(seen.begun().len(), 1);
        state.change_pack(forget(A)).0?;
        assert_eq!(seen.begun(), []);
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

    /// A member's log and snapshot restored as a node of its own: what comes
    /// from there is of that level too.
    #[test]
    fn what_a_log_brings_is_of_its_level() -> TestResult {
        let (mut leader, _) = member()?;
        let (_, logged) = leader.change_pack(begin(A));
        let mut again = shard()?;
        again.apply(&logged.ok_or("not logged")?)?;
        assert_eq!(again.stored_level(), ARCHIVE);
        Ok(())
    }

    /// A release before the level would take the policy without its class, and
    /// remove the Flows that are to be kept.
    #[test]
    fn a_policy_with_a_class_is_of_the_level_too() -> TestResult {
        let mut state = shard()?;
        let set = |entries: Vec<(&str, Term)>| {
            let entries = entries.into_iter();
            let entries = entries.map(|(key, value)| (key.as_bytes().to_vec(), value));
            parse("FLOW.POLICY.SET", &Term::Map(entries.collect()))
        };
        let plain = set(vec![("type", Term::text("t"))])?;
        let class = set(vec![
            ("type", Term::text("t")),
            ("archive", Term::text("audit")),
        ])?;
        let mut logs = Vec::new();
        for (command, level) in [(plain, None), (class, Some(ARCHIVE))] {
            let FlowCommand::PolicySet(set) = command else {
                return Err("another command".into());
            };
            let (reply, logged) = state.policy_command(PolicyCommand::Set(set));
            reply?;
            logs.push(logged.ok_or("not logged")?);
            assert_eq!(state.take_level_note(), level.map(Logged::Level));
            assert_eq!(state.stored_level() >= ARCHIVE, level.is_some());
        }
        let mut again = shard()?;
        for logged in &logs {
            again.apply(logged)?;
        }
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
