//! A Flow that comes back does no harm to the values of others, and tells none
//! that it never had.

#[cfg(test)]
mod suite {
    use wf_application::commands::flow::{Term, keys};
    use wf_consensus::group::ARCHIVE;

    use super::super::super::super::super::export::tests::suite::{parts_of, shard};
    use super::super::super::super::super::{ShardState, flow_key};
    use super::super::super::super::body::tests::suite::{TestResult, part, run, shared};
    use super::super::suite::{before, finish, kept, packed, refs, refused, restore};
    use crate::supervision::shard::Part;
    use crate::supervision::shard::command::Logged;

    fn stays(ms: i64) -> (&'static str, Term) {
        ("retention_ttl_ms", Term::Int(ms))
    }

    /// The value of `name` that Flow `id` tells.
    fn value(state: &mut ShardState, id: &str, name: &str) -> TestResult<Term> {
        let of = [
            ("id", Term::text(id)),
            ("partition_key", Term::text("p")),
            ("values", Term::Bool(true)),
        ];
        let flow = run(state, "FLOW.GET", &of)?;
        let values = flow.get(b"values").cloned().unwrap_or(Term::Nil);
        Ok(values.get(name.as_bytes()).cloned().unwrap_or(Term::Nil))
    }

    /// A shared value that is here for the Flow that came back alone.
    #[test]
    fn who_names_a_value_that_came_back_keeps_it() -> TestResult {
        let (body, _) = before()?;
        let mut state = shard()?;
        restore(&mut state, &body, Some(500))?;
        let document = keys::value_ref(&part(), 's', b"a long document", 1);
        finish(
            &mut state,
            "b",
            &[refs(&[("doc", &document)]), stays(30_000)],
        )?;
        let mut parts = parts_of(&mut state)?;
        parts.push(Part::Commit);
        let (mut new, mut parts) = (shard()?, parts.into_iter());
        new.install_from(&mut || parts.next()).ok_or("no install")?;

        for state in [&mut state, &mut new] {
            assert!(state.sweep(9_500, 10).is_some());
            assert_eq!(value(state, "a", "doc")?, Term::Nil);
            assert_eq!(value(state, "b", "doc")?, Term::text("a long document"));
            assert_eq!(kept(state), 1);
            // It goes with the last one that names it.
            assert!(state.sweep(31_000, 10).is_some());
            assert_eq!(kept(state), 0);
        }
        // One that a client put is nobody's, as before.
        let mut state = shard()?;
        let document = shared(&mut state, "a long document");
        finish(&mut state, "b", &[refs(&[("doc", &document)]), stays(1)])?;
        assert!(state.sweep(2_000, 10).is_some());
        assert_eq!(kept(&state), 1);
        Ok(())
    }

    /// The id of the Flow that had the value is used again, and the reference
    /// names what the later one has.
    #[test]
    fn who_names_the_value_of_a_later_flow_keeps_that() -> TestResult {
        let (body, _) = before()?;
        let mut state = shard()?;
        restore(&mut state, &body, None)?;
        finish(
            &mut state,
            "other",
            &[("payload", Term::text("another map")), stays(100)],
        )?;
        let owned = keys::value_ref(&part(), 'p', b"other", 1);
        finish(&mut state, "b", &[refs(&[("map", &owned)]), stays(30_000)])?;
        assert_eq!(value(&mut state, "b", "map")?, Term::text("another map"));
        assert!(state.sweep(9_001, 10).is_some());
        assert_eq!(value(&mut state, "b", "map")?, Term::text("another map"));
        Ok(())
    }

    /// It named a value that was not there, and one of the name is by now.
    #[test]
    fn a_value_it_never_had_is_not_told() -> TestResult {
        let owned = keys::value_ref(&part(), 'p', b"other", 1);
        for more in [
            refs(&[("map", &owned)]),
            ("payload_ref", Term::Bin(owned.clone())),
        ] {
            let mut state = shard()?;
            finish(&mut state, "a", &[more])?;
            let body = packed(&mut state, "a")?;
            let mut state = shard()?;
            finish(&mut state, "other", &[("payload", Term::text("a secret"))])?;
            let said = refused(restore(&mut state, &body, None));
            let named = String::from_utf8(owned.clone())?;
            assert_eq!(
                said,
                format!("ERR the Flow refers to {named}, which names another value by now")
            );
            // It comes back where there is none, and names it as it did.
            let mut state = shard()?;
            restore(&mut state, &body, None)?;
            let key = flow_key(part(), b"a".to_vec());
            assert_eq!(state.held.refs(&key), std::slice::from_ref(&owned));
            assert_eq!(kept(&state), 0);
        }
        Ok(())
    }

    /// Who reads its log finds the level there, once.
    #[test]
    fn its_level_is_noted_by_who_writes_it() -> TestResult {
        let (body, _) = before()?;
        let mut state = shard()?;
        let (_, logged) = restore(&mut state, &body, None)?;
        assert!(matches!(
            state.take_level_note(),
            Some(Logged::Level(ARCHIVE))
        ));
        let mut again = shard()?;
        again.apply(&logged)?;
        assert!(again.take_level_note().is_none());
        assert_eq!(again.stored_level(), ARCHIVE);
        Ok(())
    }

    /// Its parent heard of its end when it ended. This one waits as if it had
    /// not, so what it is told now would show.
    #[test]
    fn a_child_that_comes_back_tells_its_parent_nothing() -> TestResult {
        let mut state = shard()?;
        state.go_live();
        let of = |id: &str| [("id", Term::text(id)), ("partition_key", Term::text("p"))];
        let mut parent = of("parent").to_vec();
        parent.extend([("type", Term::text("t")), ("state", Term::text("dispatch"))]);
        run(&mut state, "FLOW.CREATE", &parent)?;
        let child = |id: &str| {
            let fields = [("id", id), ("type", "order")];
            Term::Map(
                fields
                    .map(|(name, value)| (name.into(), Term::text(value)))
                    .to_vec(),
            )
        };
        let mut spawn = of("parent").to_vec();
        spawn.extend([
            ("from_state", Term::text("dispatch")),
            ("fencing_token", Term::Int(0)),
            ("children", Term::List(vec![child("a"), child("b")])),
            ("group_id", Term::text("g")),
            ("wait", Term::text("all")),
            ("wait_state", Term::text("waiting")),
            ("success", Term::text("done")),
            ("failure", Term::text("broken")),
        ]);
        run(&mut state, "FLOW.SPAWN_CHILDREN", &spawn)?;
        let mut parts = parts_of(&mut state)?;
        parts.push(Part::Commit);
        let (mut waits, mut parts) = (shard()?, parts.into_iter());
        waits
            .install_from(&mut || parts.next())
            .ok_or("no install")?;
        waits.go_live();

        let mut cancel = of("a").to_vec();
        cancel.push(("fencing_token", Term::Int(0)));
        run(&mut state, "FLOW.CANCEL", &cancel)?;
        let body = packed(&mut state, "a")?;
        let parent = |state: &mut ShardState| {
            let flow = run(state, "FLOW.GET", &of("parent"))?;
            TestResult::Ok([flow, run(state, "FLOW.HISTORY", &of("parent"))?])
        };
        let before = parent(&mut waits)?;
        assert_eq!(state.settle_children(1_000).len(), 2);
        assert_ne!(parent(&mut state)?, before);
        waits.expire_verified_hashed(&[(part(), b"a".to_vec())], &[], None);
        let (_, logged) = restore(&mut waits, &body, None)?;
        assert_eq!(waits.settle_children(9_000).len(), 0);
        assert_eq!(parent(&mut waits)?, before);
        // Nor does it on who reads the log.
        waits.expire_verified_hashed(&[(part(), b"a".to_vec())], &[], None);
        waits.apply(&logged)?;
        assert_eq!(waits.settle_children(9_000).len(), 0);
        assert_eq!(parent(&mut waits)?, before);
        Ok(())
    }
}
