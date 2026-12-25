//! Looks at the Flows whose leases ended: each is told of once, and gives its
//! place in its limit back once.

#[cfg(test)]
mod suite {
    use std::sync::Arc;
    use std::time::Duration;

    use wf_application::commands::flow::effect::Credit;
    use wf_application::commands::flow::{self, FlowCommand, Term};
    use wf_application::commands::queue::Partition;
    use wf_storage::cold::{ColdQueue, ColdStore};

    use super::super::super::super::command::{DeltaLogged, Logged};
    use super::super::{GivenBack, MOST, ShardState};
    use crate::supervision::waiters::{
        Arrival, ArrivalCoalescer, ArrivalPartition, BucketMask, Waiters,
    };

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    const TYPE: &[u8] = b"jobs";

    fn shard(tag: &str) -> TestResult<ShardState> {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let name = format!("wf-lost-{}-{nanos}-{tag}", std::process::id());
        let store = ColdStore::open(&std::env::temp_dir().join(name))
            .map_err(|error| format!("{error:?}"))?;
        let queue = ColdQueue::spawn(&store).map_err(|error| format!("{error:?}"))?;
        let cold = (store, Arc::new(queue), (16 * 1024, Duration::ZERO));
        let mut shard = ShardState::new(60_000, cold);
        shard.go_live();
        Ok(shard)
    }

    /// Makes a Flow of `priority` in `partition` whose lease ends at `end`.
    fn leased(
        shard: &mut ShardState,
        (id, partition): (&str, &str),
        priority: u8,
        end: u64,
    ) -> TestResult {
        let partition = Partition::parse(partition.as_bytes());
        let changes = [
            Logged::Create {
                now: 1,
                partition: partition.clone(),
                id: id.into(),
                flow_type: TYPE.to_vec(),
                state: b"queued".to_vec(),
                run_at: None,
                payload: None,
                priority,
            },
            Logged::Claim {
                now: 1,
                partition,
                id: id.into(),
                expected_state: b"queued".to_vec(),
                worker: b"w".to_vec(),
                token: id.into(),
                lease_ms: end - 1,
                reclaim: false,
            },
        ];
        for change in &changes {
            shard.apply(change).map_err(|error| format!("{error:?}"))?;
        }
        // Neither is an arrival of this round.
        shard.take_freed();
        shard.take_freed_buckets();
        shard.clear_freed_entries();
        Ok(())
    }

    /// The partition, priority and number of the lost Flows told of at `now`.
    fn told(shard: &mut ShardState, now: u64) -> Vec<(ArrivalPartition, u8, usize)> {
        let any = shard.note_lost(now);
        let mut bucket = BucketMask::default();
        bucket.insert(Waiters::bucket_for(TYPE));
        let touched = shard.take_freed_buckets();
        assert_eq!(touched.contains(Waiters::bucket_for(TYPE)), any, "{now}");
        let mut out = ArrivalCoalescer::default();
        shard.drain_freed_entries(bucket, &mut out);
        let arrivals = out.into_vec().into_iter().inspect(|arrival: &Arrival| {
            assert!(arrival.lost && arrival.flow_type == TYPE, "{arrival:?}");
        });
        arrivals
            .map(|arrival| (arrival.partition, arrival.priority, arrival.count))
            .collect()
    }

    fn named(name: &str) -> ArrivalPartition {
        ArrivalPartition::Named(name.into())
    }

    #[test]
    fn each_ended_lease_is_told_of_once() -> TestResult {
        let mut shard = shard("once")?;
        assert_eq!(told(&mut shard, 500), []);
        leased(&mut shard, ("f1", "a"), 0, 1_000)?;
        leased(&mut shard, ("f2", "a"), 0, 1_010)?;
        leased(&mut shard, ("f3", "b"), 2, 1_010)?;
        leased(&mut shard, ("f4", "b"), 0, 1_300)?;
        assert_eq!(told(&mut shard, 999), []);
        let mut ended = told(&mut shard, 1_010);
        ended.sort_by_key(|&(_, priority, _)| priority);
        assert_eq!(ended, [(named("a"), 0, 2), (named("b"), 2, 1)]);
        // They still wait for a claim, and are told of no more.
        assert_eq!(told(&mut shard, 1_250), []);
        assert_eq!(told(&mut shard, 1_400), [(named("b"), 0, 1)]);
        assert_eq!(told(&mut shard, 9_000), []);
        Ok(())
    }

    /// Looks are apart, so a lease that nobody takes over costs a busy shard
    /// nothing.
    #[test]
    fn looks_are_apart_and_miss_nothing() -> TestResult {
        let mut shard = shard("apart")?;
        leased(&mut shard, ("f1", "a"), 0, 1_000)?;
        leased(&mut shard, ("f2", "a"), 0, 1_020)?;
        assert_eq!(told(&mut shard, 1_000), [(named("a"), 0, 1)]);
        assert_eq!(told(&mut shard, 1_050), []);
        assert_eq!(told(&mut shard, 1_100), [(named("a"), 0, 1)]);
        Ok(())
    }

    /// Those past the most one look tells of come with the next.
    #[test]
    fn many_ended_leases_are_told_of_over_several_looks() -> TestResult {
        let mut shard = shard("many")?;
        let flows = u64::try_from(MOST)? + 100;
        for at in 0..flows {
            leased(&mut shard, (&format!("f{at}"), "a"), 0, 1_000 + at / 2)?;
        }
        let first = told(&mut shard, 9_000);
        assert_eq!(first, [(named("a"), 0, MOST)]);
        assert_eq!(told(&mut shard, 9_100), [(named("a"), 0, 100)]);
        assert_eq!(told(&mut shard, 9_200), []);
        Ok(())
    }

    #[test]
    fn a_follower_tells_nobody() -> TestResult {
        let mut shard = shard("follower")?;
        leased(&mut shard, ("f1", "a"), 0, 1_000)?;
        shard.go_quiet();
        assert_eq!(told(&mut shard, 2_000), []);
        shard.go_live();
        assert_eq!(told(&mut shard, 2_000), [(named("a"), 0, 1)]);
        Ok(())
    }

    /// When one queue caps a look at `MOST`, no other queue emits leases past
    /// the shared watermark and the next look still respects `EVERY_MS`.
    #[test]
    fn cap_on_one_queue_holds_later_queues_and_throttles_next_look() -> TestResult {
        let mut shard = shard("cap-shared-watermark")?;
        let flows = u64::try_from(MOST)? + 100;
        for at in 0..flows {
            leased(&mut shard, (&format!("a{at}"), "a"), 0, 1_000 + at / 2)?;
        }
        leased(&mut shard, ("b-early", "b"), 1, 2_000)?;
        leased(&mut shard, ("b-late", "b"), 1, 5_000)?;

        let mut first = told(&mut shard, 9_000);
        first.sort_by_key(|&(_, priority, _)| priority);
        assert_eq!(first, [(named("a"), 0, MOST), (named("b"), 1, 1)]);

        // Still within EVERY_MS of 9_000 even though lost_until == 3_047.
        assert_eq!(told(&mut shard, 9_050), []);

        let mut second = told(&mut shard, 9_100);
        second.sort_by_key(|&(_, priority, _)| priority);
        assert_eq!(second, [(named("a"), 0, 100), (named("b"), 1, 1)]);
        assert_eq!(told(&mut shard, 9_200), []);
        Ok(())
    }

    /// Stepping down resets `lost_until` and `lost_checked_at` so leases that
    /// expired earlier or during a follower term are reported on re-election.
    #[test]
    fn go_quiet_resets_lost_watermark_for_re_election() -> TestResult {
        let mut shard = shard("re-elect")?;
        leased(&mut shard, ("f1", "a"), 0, 1_000)?;
        assert_eq!(told(&mut shard, 2_000), [(named("a"), 0, 1)]);
        assert_eq!(told(&mut shard, 2_200), []);

        shard.go_quiet();
        leased(&mut shard, ("f2", "a"), 0, 1_500)?;
        assert_eq!(told(&mut shard, 2_250), []);

        shard.go_live();
        assert_eq!(told(&mut shard, 2_250), [(named("a"), 0, 2)]);
        Ok(())
    }

    /// Makes a Flow in partition `a` that runs on the credit `id` until `end`.
    fn governed(shard: &mut ShardState, id: &str, end: u64) -> TestResult {
        let partition = Partition::parse(b"a");
        let changes = [
            Logged::Create {
                now: 1,
                partition: partition.clone(),
                id: id.into(),
                flow_type: TYPE.to_vec(),
                state: b"queued".to_vec(),
                run_at: None,
                payload: None,
                priority: 0,
            },
            Logged::Delta(DeltaLogged::ClaimCredited {
                now: 1,
                partition,
                id: id.into(),
                expected_state: b"queued".to_vec(),
                worker: b"w".to_vec(),
                token: id.into(),
                lease_ms: end - 1,
                reclaim: false,
                scope: b"limit".to_vec(),
                shard_id: 0,
                reservation_id: id.into(),
            }),
        ];
        for change in &changes {
            shard.apply(change).map_err(|error| format!("{error:?}"))?;
        }
        Ok(())
    }

    /// The credits given back at `now`, by reservation, and whether more are left.
    fn given_back(shard: &mut ShardState, now: u64) -> (Vec<String>, bool) {
        let GivenBack { places, more } = shard.give_back_lost(now);
        let mut ids: Vec<String> = shard
            .take_credit_releases()
            .into_iter()
            .map(|credit| String::from_utf8_lossy(&credit.reservation_id).into_owned())
            .collect();
        assert_eq!(ids.len(), places, "at {now}");
        ids.sort();
        (ids, more)
    }

    #[test]
    fn the_place_of_an_ended_lease_is_given_back_once() -> TestResult {
        let mut shard = shard("places")?;
        governed(&mut shard, "f1", 1_000)?;
        governed(&mut shard, "f2", 2_000)?;
        leased(&mut shard, ("free", "a"), 0, 1_000)?;
        assert_eq!(given_back(&mut shard, 999), (vec![], false));
        assert_eq!(given_back(&mut shard, 1_500), (vec!["f1".into()], false));
        assert_eq!(given_back(&mut shard, 1_600), (vec![], false));
        assert_eq!(given_back(&mut shard, 2_000), (vec!["f2".into()], false));
        // A look by a clock far ahead hides none of the leases that come.
        assert_eq!(given_back(&mut shard, 900_000), (vec![], false));
        governed(&mut shard, "f3", 2_001)?;
        assert_eq!(given_back(&mut shard, 2_500), (vec!["f3".into()], false));
        // The next leader looks at all of them again.
        shard.go_quiet();
        shard.go_live();
        let all = vec!["f1".into(), "f2".into(), "f3".into()];
        assert_eq!(given_back(&mut shard, 2_500), (all, false));
        Ok(())
    }

    /// Callers time leases, too: one whose clock is behind takes a lease that
    /// ends before those that were looked at.
    #[test]
    fn a_lease_that_ends_before_the_last_look_is_looked_at_too() -> TestResult {
        let mut shard = shard("behind")?;
        governed(&mut shard, "f1", 1_000)?;
        shard.take_freed();
        shard.take_freed_buckets();
        shard.clear_freed_entries();
        assert_eq!(given_back(&mut shard, 1_500), (vec!["f1".into()], false));
        assert_eq!(told(&mut shard, 1_500), [(named("a"), 0, 1)]);
        governed(&mut shard, "f2", 900)?;
        assert_eq!(given_back(&mut shard, 1_600), (vec!["f2".into()], false));
        assert_eq!(given_back(&mut shard, 1_600), (vec![], false));
        shard.take_freed();
        shard.take_freed_buckets();
        shard.clear_freed_entries();
        let heard: usize = told(&mut shard, 1_600).iter().map(|told| told.2).sum();
        assert!(heard >= 1, "nobody hears of f2");
        assert_eq!(told(&mut shard, 1_700), []);
        Ok(())
    }

    #[test]
    fn the_places_of_many_lost_flows_are_given_back_over_several_looks() -> TestResult {
        let mut shard = shard("many-places")?;
        let flows = u64::try_from(MOST)? + 100;
        for at in 0..flows {
            governed(&mut shard, &format!("f{at}"), 1_000 + at)?;
        }
        let (first, more) = given_back(&mut shard, 90_000);
        assert_eq!((first.len(), more), (MOST, true));
        let (rest, more) = given_back(&mut shard, 90_000);
        assert_eq!((rest.len(), more), (100, false));
        assert_eq!(given_back(&mut shard, 90_000), (vec![], false));
        Ok(())
    }

    /// An extension renews its credit first, on another shard. A look between the
    /// two gives the Flow's place back, so the credit is renewed once more.
    #[test]
    fn an_extension_renews_again_when_its_place_was_given_back_meanwhile() -> TestResult {
        let mut shard = shard("renew-again")?;
        governed(&mut shard, "f1", 1_000)?;
        let partition = Partition::parse(b"a");
        let options = [
            ("id", Term::text("f1")),
            ("partition_key", Term::text("a")),
            ("lease_token", Term::text("f1")),
            ("fencing_token", Term::Int(1)),
            ("lease_ms", Term::Int(500)),
            ("now_ms", Term::Int(1_200)),
        ];
        let options = options.map(|(key, value)| (key.as_bytes().to_vec(), value));
        let mut extend = flow::parse("FLOW.EXTEND_LEASE", &Term::Map(options.to_vec()))?;
        let renewal = |shard: &ShardState, extend: &FlowCommand| {
            shard
                .unrenewed_extension(1_200, extend, &partition)
                .map(|renewal| (renewal.again, renewal.released))
        };
        let renewed = |extend: &mut FlowCommand, release: u64| {
            if let FlowCommand::Mutate(mutation) = extend
                && let flow::mutate::Change::ExtendLease { renewed, .. } = &mut mutation.change
            {
                *renewed = Some(release);
            }
        };
        assert_eq!(renewal(&shard, &extend), Some((true, 0)));
        renewed(&mut extend, 0);
        assert_eq!(renewal(&shard, &extend), None, "nobody asked for its place");
        assert_eq!(given_back(&mut shard, 1_100), (vec!["f1".into()], false));
        assert_eq!(renewal(&shard, &extend), Some((true, 1)));
        renewed(&mut extend, 1);
        assert_eq!(renewal(&shard, &extend), None);

        // Its worker sent another one, which is refused: that gives back the
        // place both took again, so this one takes it once more.
        let key = (partition.clone(), b"f1".to_vec());
        let credit = || Credit {
            scope: b"limit".to_vec(),
            shard_id: 0,
            reservation_id: b"f1".to_vec(),
        };
        shard.not_extended(&key, credit());
        assert_eq!(shard.take_credit_releases(), [credit()]);
        assert_eq!(renewal(&shard, &extend), Some((true, 2)));
        // Had this one got through first, the Flow would have its place.
        let again = shard.on_place_taken_again(&extend, &partition);
        assert_eq!(again.as_deref(), Some(b"f1".as_slice()));
        shard.place_taken_again(b"f1");
        shard.not_extended(&key, credit());
        assert_eq!(shard.take_credit_releases(), []);
        // One refused as another claim has the Flow gives back what it took.
        let other = (partition.clone(), b"f2".to_vec());
        shard.not_extended(&other, credit());
        assert_eq!(shard.take_credit_releases(), [credit()]);
        Ok(())
    }
}
