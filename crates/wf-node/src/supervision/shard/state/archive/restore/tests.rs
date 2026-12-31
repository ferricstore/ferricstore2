//! A Flow of a pack comes back as it was, with the values that were gone, and
//! goes again with them.

mod values;

#[cfg(test)]
pub(in super::super) mod suite {
    use wf_application::commands::flow::record::FromPack;
    use wf_application::commands::flow::{Term, keys};
    use wf_application::commands::queue::ServiceError;

    use super::super::super::super::export::tests::suite::{parts_of, shard};
    use super::super::super::super::{ShardState, flow_key};
    use super::super::super::body::tests::suite::{self, TestResult, image, part, run, shared};
    use super::super::super::{about, body};
    use super::super::Restore;
    use crate::supervision::shard::Part;
    use crate::supervision::shard::command::Logged;

    const PACK: &[u8] = b"01a2c9ff-03c6-7d45-8cef-054731c16be8";

    /// Makes Flow `id` of partition `p`, with `more`, and finishes it at 1,000.
    pub(in super::super::super) fn finish(
        state: &mut ShardState,
        id: &str,
        more: &[(&str, Term)],
    ) -> TestResult {
        let mut start = vec![
            ("id", Term::text(id)),
            ("type", Term::text("order")),
            ("initial_state", Term::text("work")),
            ("partition_key", Term::text("p")),
            ("worker", Term::text("w")),
            ("lease_ms", Term::Int(60_000)),
        ];
        start.extend_from_slice(more);
        let leased = run(state, "FLOW.START_AND_CLAIM", &start)?;
        let of = |key: &[u8]| leased.get(key).cloned().unwrap_or(Term::Nil);
        let done = [
            ("id", Term::text(id)),
            ("partition_key", Term::text("p")),
            ("lease_token", of(b"lease_token")),
            ("fencing_token", of(b"fencing_token")),
            ("result", Term::text("what came of it")),
        ];
        run(state, "FLOW.COMPLETE", &done)?;
        Ok(())
    }

    pub(super) fn refs(refs: &[(&str, &Vec<u8>)]) -> (&'static str, Term) {
        let refs = refs.iter();
        let refs =
            refs.map(|(name, value)| (name.as_bytes().to_vec(), Term::Bin((*value).clone())));
        ("value_refs", Term::Map(refs.collect()))
    }

    /// What a pack has of Flow `id`.
    pub(in super::super::super) fn packed(state: &mut ShardState, id: &str) -> TestResult<Vec<u8>> {
        let (_, image) = image(state, id)?;
        let about = about(&image).ok_or("no Flow")?;
        let held = state.held.refs(&flow_key(part(), id.into())).to_vec();
        let mut refs = about.refs;
        refs.extend(held);
        refs.sort();
        refs.dedup();
        let values = state.values_of(1_000, refs).map_err(|_| "unread")?;
        body(5, &image, &values).ok_or_else(|| "too long".into())
    }

    /// Brings Flow `a` of `body` back at 9,000.
    pub(in super::super::super) fn restore(
        state: &mut ShardState,
        body: &[u8],
        retention_ttl_ms: Option<u64>,
    ) -> Result<(Term, Logged), ServiceError> {
        let restore = Restore {
            key: (part(), b"a".to_vec()),
            retention_ttl_ms,
            pack: PACK.to_vec(),
            body: body.to_vec(),
        };
        state.restore_packed(9_000, &restore)
    }

    pub(super) fn refused(answer: Result<(Term, Logged), ServiceError>) -> String {
        match answer {
            Ok((term, _)) => format!("not refused: {term:?}"),
            Err(error) => error.to_string(),
        }
    }

    /// All that a client can ask of Flow `a`.
    pub(in super::super::super) fn told(state: &mut ShardState) -> TestResult<[Term; 2]> {
        let of = [("id", Term::text("a")), ("partition_key", Term::text("p"))];
        let mut whole = of.to_vec();
        whole.extend([("payload", Term::Bool(true)), ("values", Term::Bool(true))]);
        let mut flow = run(state, "FLOW.GET", &whole)?;
        // When it goes is another time now.
        if let Term::Map(fields) = &mut flow {
            fields.retain(|(name, _)| name != b"terminal_retention_until_ms");
        }
        Ok([flow, run(state, "FLOW.HISTORY", &of)?])
    }

    /// How many values are here for no Flow or for others than their own.
    pub(super) fn kept(state: &ShardState) -> usize {
        state.shared_values(9_000).len()
    }

    /// The Flow, in a shard that has none of its values any more.
    pub(super) fn before() -> TestResult<(Vec<u8>, [Term; 2])> {
        let mut state = shard()?;
        finish(&mut state, "other", &[("payload", Term::text("a map"))])?;
        let owned = keys::value_ref(&part(), 'p', b"other", 1);
        let document = shared(&mut state, "a long document");
        let payload = shared(&mut state, "what it is about");
        let more = [
            refs(&[("doc", &document), ("map", &owned)]),
            ("payload_ref", Term::Bin(payload)),
            ("retention_ttl_ms", Term::Int(30_000)),
            (
                "attributes",
                Term::Map(vec![(b"city".to_vec(), Term::text("Haifa"))]),
            ),
        ];
        finish(&mut state, "a", &more)?;
        Ok((packed(&mut state, "a")?, told(&mut state)?))
    }

    #[test]
    fn it_is_as_it_was_and_goes_with_its_values() -> TestResult {
        let (body, then) = before()?;
        let mut state = shard()?;
        let (answer, logged) = restore(&mut state, &body, Some(500))?;
        assert_eq!(told(&mut state)?, then);
        let short = [("id", Term::text("a")), ("partition_key", Term::text("p"))];
        assert_eq!(answer, run(&mut state, "FLOW.GET", &short)?);
        assert_eq!(kept(&state), 3);

        // Another member does what the log says.
        let mut follower = shard()?;
        follower.apply(&logged)?;
        assert_eq!(told(&mut follower)?, then);
        assert_eq!(follower.holdings(), state.holdings());
        // And a new one gets it in a snapshot.
        let mut parts = parts_of(&mut state)?;
        parts.push(Part::Commit);
        let (mut new, mut parts) = (shard()?, parts.into_iter());
        new.install_from(&mut || parts.next()).ok_or("no install")?;
        assert_eq!(told(&mut new)?, then);
        assert_eq!(new.holdings(), state.holdings());

        for state in [&mut state, &mut follower, &mut new] {
            assert_eq!(state.sweep(9_499, 10), None);
            assert!(state.sweep(9_500, 10).is_some());
            assert_eq!(told(state)?[0], Term::Nil);
            assert_eq!((kept(state), state.holdings().len()), (0, 0));
        }
        Ok(())
    }

    #[test]
    fn it_stays_as_long_as_it_did_before_when_nothing_is_said() -> TestResult {
        let (body, _) = before()?;
        let mut state = shard()?;
        let (_, logged) = restore(&mut state, &body, None)?;
        let Logged::Restored(restored) = logged else {
            return Err(format!("{logged:?}").into());
        };
        assert_eq!(restored.until, 39_000);
        // One without a retention of its own has the node's, 60,000.
        let mut state = shard()?;
        finish(&mut state, "a", &[])?;
        let body = packed(&mut state, "a")?;
        let mut state = shard()?;
        restore(&mut state, &body, None)?;
        assert_eq!(state.sweep(68_999, 10), None);
        assert!(state.sweep(69_000, 10).is_some());
        Ok(())
    }

    /// What tells the archiver that a pack has it already.
    #[test]
    fn it_says_which_pack_it_is_from() -> TestResult {
        let (body, _) = before()?;
        let mut state = shard()?;
        restore(&mut state, &body, None)?;
        let (version, image) = image(&state, "a")?;
        let from = FromPack {
            pack: PACK.to_vec(),
            version,
        };
        let told = about(&image).ok_or("no Flow")?;
        assert_eq!(told.from_pack, Some(from.clone()));
        assert_eq!(told.version, version);
        // It is another one once something was done to it.
        let signal = [
            ("id", Term::text("a")),
            ("partition_key", Term::text("p")),
            ("signal", Term::text("seen")),
        ];
        run(&mut state, "FLOW.SIGNAL", &signal)?;
        let (_, image) = suite::image(&state, "a")?;
        let told = about(&image).ok_or("no Flow")?;
        assert_eq!(told.from_pack, Some(from));
        assert!(told.version > version);
        Ok(())
    }

    /// A value that a client put for others is not the Flow's to remove.
    #[test]
    fn values_that_are_here_stay_as_they_are() -> TestResult {
        let (body, then) = before()?;
        let mut state = shard()?;
        shared(&mut state, "a long document");
        let more = [
            ("payload", Term::text("a map")),
            ("retention_ttl_ms", Term::Int(100)),
        ];
        finish(&mut state, "other", &more)?;
        let (_, logged) = restore(&mut state, &body, Some(500))?;
        let Logged::Restored(restored) = logged else {
            return Err(format!("{logged:?}").into());
        };
        let [payload] = restored.values.as_slice() else {
            return Err(format!("{:?}", restored.values).into());
        };
        assert_eq!(payload.1, b"what it is about");
        // The other Flow's value stays for this one.
        assert!(state.sweep(9_001, 10).is_some());
        assert_eq!(told(&mut state)?, then);
        assert_eq!(kept(&state), 3);
        assert!(state.sweep(9_500, 10).is_some());
        assert_eq!(told(&mut state)?[0], Term::Nil);
        assert_eq!(kept(&state), 1);
        Ok(())
    }

    #[test]
    fn what_cannot_come_back_whole_is_refused() -> TestResult {
        let (body, _) = before()?;
        // It is here.
        let mut state = shard()?;
        finish(&mut state, "a", &[])?;
        let said = refused(restore(&mut state, &body, None));
        assert_eq!(said, "ERR flow already exists");
        // The reference names what another Flow of the same id has.
        let mut state = shard()?;
        finish(
            &mut state,
            "other",
            &[("payload", Term::text("another map"))],
        )?;
        let said = refused(restore(&mut state, &body, None));
        let reference = keys::value_ref(&part(), 'p', b"other", 1);
        assert_eq!(
            said,
            format!(
                "ERR the Flow refers to {}, which names another value by now",
                String::from_utf8(reference)?
            )
        );
        // It is more than one change may take.
        let mut state = shard()?;
        state.keep_within(1_000);
        let said = refused(restore(&mut state, &body, None));
        assert!(
            said.starts_with("ERR flow is too large: it would take ")
                && said.ends_with(" bytes and may take at most 969"),
            "{said}"
        );
        // A byte of it is another.
        let mut state = shard()?;
        for (at, why) in [
            (0, "a later release wrote the Flow"),
            (9, "the Flow is not what was written"),
        ] {
            let mut body = body.clone();
            *body.get_mut(at).ok_or("short")? ^= 0xff;
            let said = refused(restore(&mut state, &body, None));
            assert_eq!(said, format!("ERR it cannot come back: {why}"));
        }
        assert_eq!((told(&mut state)?[0].clone(), kept(&state)), (Term::Nil, 0));
        Ok(())
    }

    /// The pack of another Flow, by a fault of the index.
    #[test]
    fn another_flow_is_refused() -> TestResult {
        let mut state = shard()?;
        finish(&mut state, "b", &[])?;
        let body = packed(&mut state, "b")?;
        let said = refused(restore(&mut shard()?, &body, None));
        assert_eq!(
            said,
            "ERR it cannot come back: the Flow is not what was written"
        );
        Ok(())
    }
}
