//! A Flow of a pack is told as it was told when it was here.

#[cfg(test)]
mod suite {
    use wf_application::commands::flow::get::GetFlow;
    use wf_application::commands::flow::history::HistoryQuery;
    use wf_application::commands::flow::record::{Include, Values};
    use wf_application::commands::flow::{FlowCommand, Term};

    use super::super::super::super::ShardState;
    use super::super::super::super::export::tests::suite::shard;
    use super::super::super::body;
    use super::super::super::body::tests::suite::{TestResult, finish, image, part, run};
    use super::super::{Ask, Unshown, shown};
    use crate::supervision::shard::command::RoundLog;

    type Held = Vec<(Vec<u8>, Vec<u8>)>;

    const ALL: Ask = Ask {
        events: 0,
        max_bytes: u64::MAX,
        retention_ms: 60_000,
    };

    /// What `command` answers.
    fn told(state: &mut ShardState, command: FlowCommand) -> TestResult<Term> {
        Ok(state.execute_into(1_000, command, part(), &mut RoundLog::default())?)
    }

    /// What `FLOW.GET` tells of Flow `id`, up to values of `max_bytes`.
    fn got(state: &mut ShardState, id: &str, max_bytes: u64) -> TestResult<Vec<(Vec<u8>, Term)>> {
        let get = GetFlow {
            id: id.into(),
            partition_key: Some(b"p".to_vec()),
            include: Include {
                payload: true,
                max_bytes,
                values: Values::All,
                value_max_bytes: Some(max_bytes),
            },
            reader: None,
        };
        match told(state, FlowCommand::Get(get))? {
            Term::Map(fields) => Ok(sorted(fields)),
            other => Err(format!("{other:?}").into()),
        }
    }

    fn sorted(mut fields: Vec<(Vec<u8>, Term)>) -> Vec<(Vec<u8>, Term)> {
        fields.sort_by(|(a, _), (b, _)| a.cmp(b));
        fields
    }

    /// A finished Flow with everything one can have, and its values.
    fn full(state: &mut ShardState) -> TestResult<Held> {
        let refs = finish(state, "a")?;
        let put = [
            ("name", Term::text("note")),
            ("owner_flow_id", Term::text("a")),
            ("partition_key", Term::text("p")),
            ("value", Term::text("a note of its own")),
        ];
        run(state, "FLOW.VALUE.PUT", &put)?;
        let mut values = Vec::new();
        for reference in refs {
            let bytes = state.stored_value(1_000, &reference).ok().flatten();
            values.push((reference, bytes.ok_or("no value")?));
        }
        Ok(values)
    }

    fn packed(state: &ShardState, values: &[(Vec<u8>, Vec<u8>)]) -> TestResult<Vec<u8>> {
        let (_, image) = image(state, "a")?;
        Ok(body(5, &image, values).ok_or("no body")?)
    }

    #[test]
    fn it_has_every_field_and_value_that_a_get_told() -> TestResult {
        let mut state = shard()?;
        let values = full(&mut state)?;
        let body = packed(&state, &values)?;
        let expected = got(&mut state, "a", u64::MAX)?;
        let named = |what: &str| {
            let mut fields = expected.iter();
            let field = fields.find(|(name, _)| name == what.as_bytes());
            field.map(|(_, value)| value.clone())
        };
        assert_eq!(named("payload"), Some(Term::text("what it is about")));
        assert_eq!(named("result"), Some(Term::text("what came of it")));
        let own = named("values").ok_or("no values")?;
        assert_eq!(own.get(b"doc"), Some(&Term::text("a long document")));
        assert_eq!(own.get(b"note"), Some(&Term::text("a note of its own")));
        assert_eq!(shown(&body, ALL).map(sorted), Ok(expected));
        Ok(())
    }

    #[test]
    fn a_value_over_the_limit_is_told_by_its_size() -> TestResult {
        let mut state = shard()?;
        let values = full(&mut state)?;
        let body = packed(&state, &values)?;
        for max_bytes in [0, 15, 16] {
            let ask = Ask { max_bytes, ..ALL };
            let expected = got(&mut state, "a", max_bytes)?;
            assert_eq!(shown(&body, ask).map(sorted), Ok(expected), "{max_bytes}");
        }
        Ok(())
    }

    /// One that was gone when the pack was made.
    #[test]
    fn a_value_that_is_not_in_the_pack_is_missing() -> TestResult {
        let mut state = shard()?;
        full(&mut state)?;
        let body = packed(&state, &[])?;
        let told = Term::Map(shown(&body, ALL).map_err(|why| format!("{why:?}"))?);
        assert_eq!(told.get(b"payload"), Some(&Term::Nil));
        assert_eq!(told.get(b"payload_missing"), Some(&Term::Bool(true)));
        let own = told.get(b"values").ok_or("no values")?;
        assert_eq!(own.get(b"doc"), None);
        assert!(own.get(b"note").is_some());
        Ok(())
    }

    #[test]
    fn its_last_events_are_told_as_its_history_was() -> TestResult {
        let mut state = shard()?;
        let values = full(&mut state)?;
        let body = packed(&state, &values)?;
        let whole = HistoryQuery {
            id: b"a".to_vec(),
            partition_key: Some(b"p".to_vec()),
            count: 100,
            ..HistoryQuery::default()
        };
        let Term::List(whole) = told(&mut state, FlowCommand::History(whole))? else {
            return Err("no history".into());
        };
        assert_eq!(whole.len(), 3);
        for events in [1, 2, 3, 100] {
            let told = shown(&body, Ask { events, ..ALL });
            let told = Term::Map(told.map_err(|why| format!("{why:?}"))?);
            let last = whole.iter().skip(whole.len().saturating_sub(events));
            let last = Term::List(last.cloned().collect());
            assert_eq!(told.get(b"history"), Some(&last), "{events}");
        }
        Ok(())
    }

    /// A Flow that says nothing of its own was kept as long as the node keeps
    /// one.
    #[test]
    fn a_plain_flow_has_the_node_s_retention() -> TestResult {
        let mut state = shard()?;
        let create = [
            ("id", Term::text("a")),
            ("type", Term::text("order")),
            ("state", Term::text("work")),
            ("partition_key", Term::text("p")),
        ];
        run(&mut state, "FLOW.CREATE", &create)?;
        let cancel = [
            ("id", Term::text("a")),
            ("partition_key", Term::text("p")),
            ("fencing_token", Term::Int(0)),
        ];
        run(&mut state, "FLOW.CANCEL", &cancel)?;
        let body = packed(&state, &[])?;
        let expected = got(&mut state, "a", u64::MAX)?;
        assert_eq!(shown(&body, ALL).map(sorted), Ok(expected));
        Ok(())
    }

    #[test]
    fn what_a_later_release_wrote_is_told_from_what_is_damaged() -> TestResult {
        let mut state = shard()?;
        let values = full(&mut state)?;
        let body = packed(&state, &values)?;
        for (at, byte) in [(0, 2), (1, 1)] {
            let mut newer = body.clone();
            *newer.get_mut(at).ok_or("short")? = byte;
            assert_eq!(shown(&newer, ALL), Err(Unshown::Newer));
        }
        for cut in [0, 2, 20, body.len() - 1] {
            assert_eq!(shown(&body[..cut], ALL), Err(Unshown::Damaged), "{cut}");
        }
        let more = [body.as_slice(), &[0]].concat();
        assert_eq!(shown(&more, ALL), Err(Unshown::Damaged));
        Ok(())
    }
}
