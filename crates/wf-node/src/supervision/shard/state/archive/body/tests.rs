//! A Flow's body in a pack has all that a read of the Flow could tell.

#[cfg(test)]
pub(in super::super) mod suite {
    use std::sync::Arc;
    use std::time::Duration;

    use wf_application::commands::flow::policy::{FlowPolicy, Installed};
    use wf_application::commands::flow::{self, Term, keys};
    use wf_application::commands::queue::Partition;

    use super::super::super::super::export::tests::suite::shard;
    use super::super::super::super::{ShardState, flow_key};
    use super::super::super::{Image, Imaged, Most, Packed};
    use super::super::{About, about, body};
    use crate::supervision::shard::command::RoundLog;
    use crate::supervision::shard::state::cold::form::image_parts;

    pub(in super::super::super) type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    pub(in super::super::super) fn part() -> Partition {
        Partition::parse(b"p")
    }

    pub(in super::super::super) fn run(
        state: &mut ShardState,
        name: &str,
        entries: &[(&str, Term)],
    ) -> TestResult<Term> {
        let entries = entries.iter();
        let entries = entries.map(|(key, value)| (key.as_bytes().to_vec(), value.clone()));
        let command = flow::parse(name, &Term::Map(entries.collect()))?;
        Ok(state.execute_into(1_000, command, part(), &mut RoundLog::default())?)
    }

    /// Stores `value` for every Flow of the partition; its reference.
    pub(in super::super::super) fn shared(state: &mut ShardState, value: &str) -> Vec<u8> {
        let reference = keys::value_ref(&part(), 's', value.as_bytes(), 1);
        state.store_shared(part(), reference.clone(), value.into(), None);
        reference
    }

    /// Finishes Flow `id`, which has a value and its payload by reference; the
    /// two references.
    pub(in super::super::super) fn finish(
        state: &mut ShardState,
        id: &str,
    ) -> TestResult<[Vec<u8>; 2]> {
        let document = shared(state, "a long document");
        let payload = shared(state, "what it is about");
        let refs = vec![(b"doc".to_vec(), Term::Bin(document.clone()))];
        let start = [
            ("id", Term::text(id)),
            ("type", Term::text("order")),
            ("initial_state", Term::text("work")),
            ("partition_key", Term::text("p")),
            ("payload_ref", Term::Bin(payload.clone())),
            ("value_refs", Term::Map(refs)),
            ("retention_ttl_ms", Term::Int(1)),
            ("worker", Term::text("w")),
            ("lease_ms", Term::Int(60_000)),
        ];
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
        Ok([document, payload])
    }

    /// Has the finished Flows wait for the class `audit`.
    fn set_aside(state: &mut ShardState) -> TestResult {
        let policy = FlowPolicy {
            archive: Some("audit".to_owned()),
            ..FlowPolicy::default()
        };
        let installed = Installed::new(b"order".to_vec(), 1, policy)?;
        state.install_policy(Arc::new(installed));
        assert_eq!(state.sweep(5_000, 10), None);
        Ok(())
    }

    /// The image of Flow `id`, which is not on disk, and its version.
    pub(in super::super::super) fn image(
        state: &ShardState,
        id: &str,
    ) -> TestResult<(u64, Vec<u8>)> {
        match state.aside_image(&flow_key(part(), id.into())).0 {
            Image::Here(version, image) => Ok((version, image)),
            other => Err(format!("not here: {other:?}").into()),
        }
    }

    #[test]
    fn an_image_says_whose_it_is_and_what_it_only_names() -> TestResult {
        let mut state = shard()?;
        let refs = finish(&mut state, "a")?;
        let (version, image) = image(&state, "a")?;
        let expected = About {
            key: (part(), b"a".to_vec()),
            flow_type: b"order".to_vec(),
            state: b"completed".to_vec(),
            created_at_ms: 1_000,
            finished_at_ms: 1_000,
            version,
            refs: refs.to_vec(),
            from_pack: None,
        };
        assert_eq!(about(&image), Some(expected));
        // One whose record is cut goes into no pack; a cold file's checksum
        // finds every other cut.
        for short in [0, 10, image.len() / 2] {
            assert_eq!(about(&image[..short]), None);
        }
        Ok(())
    }

    #[test]
    fn a_flow_that_did_not_finish_goes_into_no_pack() -> TestResult {
        let mut state = shard()?;
        let create = [
            ("id", Term::text("a")),
            ("type", Term::text("order")),
            ("state", Term::text("work")),
            ("partition_key", Term::text("p")),
        ];
        run(&mut state, "FLOW.CREATE", &create)?;
        assert_eq!(about(&image(&state, "a")?.1), None);
        Ok(())
    }

    #[test]
    fn a_body_has_the_image_and_the_values() -> TestResult {
        let mut state = shard()?;
        let [document, payload] = finish(&mut state, "a")?;
        let (_, image) = image(&state, "a")?;
        let values = [
            (document, b"a long document".to_vec()),
            (payload, b"what it is about".to_vec()),
        ];
        let with = |bytes: &[u8]| -> TestResult<Vec<u8>> {
            let length = u32::try_from(bytes.len())?.to_be_bytes();
            Ok([length.as_slice(), bytes].concat())
        };
        let mut expected = vec![1, 0, 5];
        expected.extend(with(&image)?);
        expected.extend(2_u32.to_be_bytes());
        for (reference, bytes) in &values {
            expected.extend(with(reference)?);
            expected.extend(with(bytes)?);
        }
        assert_eq!(body(5, &image, &values), Some(expected));
        let (flow, history) = image_parts(&image).ok_or("no Flow")?;
        assert_eq!((flow.id, history.len()), (b"a".to_vec(), 2));
        Ok(())
    }

    #[test]
    fn a_flow_that_waits_counts_what_it_takes_once_it_is_on_disk() -> TestResult {
        let mut state = shard()?;
        for id in ["a", "b"] {
            finish(&mut state, id)?;
        }
        let (_, image) = image(&state, "a")?;
        set_aside(&mut state)?;
        let waits = |state: &ShardState| state.waiting().remove("audit");
        let waiting = waits(&state).ok_or("none waits")?;
        assert_eq!((waiting.flows, waiting.bytes), (2, 0));
        state.cool();
        state.settle_cold(Duration::from_secs(20));
        let waiting = waits(&state).ok_or("none waits")?;
        let bytes = u64::try_from(image.len())?.saturating_mul(2);
        assert_eq!((waiting.flows, waiting.bytes), (2, bytes));
        Ok(())
    }

    /// The first went while its pack was written, and another took its id and
    /// came to the same version.
    #[test]
    fn a_new_flow_of_the_same_id_and_version_is_not_the_one_in_the_pack() -> TestResult {
        let mut state = shard()?;
        finish(&mut state, "a")?;
        set_aside(&mut state)?;
        let many = Most {
            flows: 10,
            bytes: 1 << 30,
        };
        let taken = state.take_aside("audit", None, many);
        let [first] = taken.as_slice() else {
            return Err(format!("{taken:?}").into());
        };
        let Image::Here(version, _) = &first.image else {
            return Err("it went to disk".into());
        };
        let packed = Packed {
            key: first.key.clone(),
            image: Imaged::Here {
                version: *version,
                ends: first.ends,
            },
        };
        assert!(state.is_packed(&packed));
        state.expire(std::slice::from_ref(&first.key), Some(5_000));
        finish(&mut state, "a")?;
        assert_eq!(image(&state, "a")?.0, *version);
        assert_eq!(state.remove_packed(6_000, vec![packed]), None);
        assert!(image(&state, "a").is_ok());
        Ok(())
    }

    #[test]
    fn one_flow_that_is_not_on_disk_is_written_down_at_a_time() -> TestResult {
        let mut state = shard()?;
        for id in ["a", "b"] {
            finish(&mut state, id)?;
        }
        set_aside(&mut state)?;
        let many = Most {
            flows: 10,
            bytes: 1 << 30,
        };
        let mut after = None;
        for id in ["a", "b"] {
            let taken = state.take_aside("audit", after, many);
            let [flow] = taken.as_slice() else {
                return Err(format!("{taken:?}").into());
            };
            let (version, image) = image(&state, id)?;
            assert_eq!(flow.image, Image::Here(version, image));
            after = Some(flow.ends);
            let packed = |version, ends| Packed {
                key: flow.key.clone(),
                image: Imaged::Here { version, ends },
            };
            let (at, sequence) = flow.ends;
            assert!(state.is_packed(&packed(version, flow.ends)));
            assert!(!state.is_packed(&packed(version + 1, flow.ends)));
            assert!(!state.is_packed(&packed(version, (at, sequence + 1))));
        }
        assert_eq!(state.take_aside("audit", after, many), Vec::new());
        Ok(())
    }
}
