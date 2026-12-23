//! Tells the claims that wait of Flows whose worker is lost (ADR-013): its lease
//! ended, and a claim that reclaims may take over. A claim that looked before
//! the lease was taken knows nothing of it.

use super::cold::names::STATE_RUNNING;
use super::freed::FreedEntry;
use super::{QueueKey, ShardState};

/// How long after one look for ended leases the next comes, in milliseconds. An
/// idle shard wakes about as often.
const EVERY_MS: u64 = 100;
/// About how many Flows of one type and priority are told of in one look; more
/// wait for the next.
const MOST: usize = 4_096;

impl ShardState {
    /// Notes the Flows whose leases ended since the last look, as arrivals of
    /// this round, and returns whether there are any. Costs one comparison while
    /// no lease has ended.
    pub(crate) fn note_lost(&mut self, now: u64) -> bool {
        let next = self.lost_checked_at.saturating_add(EVERY_MS);
        if !self.live || self.earliest_lease() > now || now < next {
            return false;
        }
        let since = (self.lost_until.saturating_add(1), 0);
        let mut until = now;
        for (type_id, priority) in self.type_buckets.ended_leases(now) {
            let queue = QueueKey {
                type_id,
                state_id: STATE_RUNNING,
                priority,
            };
            let by = self
                .queues
                .get(&queue)
                .and_then(|leases| {
                    leases
                        .range(since..=(until, u64::MAX))
                        .nth(MOST.saturating_sub(1))
                })
                .map_or(until, |(&(at, _), _)| at);
            until = until.min(by);
        }
        let mut any = false;
        let records = &self.records;
        for (type_id, priority) in self.type_buckets.ended_leases(now) {
            let queue = QueueKey {
                type_id,
                state_id: STATE_RUNNING,
                priority,
            };
            let bucket = self.names.epoch_bucket(type_id);
            let ended = self
                .queues
                .get(&queue)
                .into_iter()
                .flat_map(|leases| leases.range(since..=(until, u64::MAX)))
                .filter_map(|(_, &slot)| records.slot(slot));
            for entry in ended {
                any = true;
                self.freed.push_entry(FreedEntry {
                    type_id,
                    state_id: STATE_RUNNING,
                    part_id: entry.part_id,
                    priority,
                    bucket,
                });
            }
        }
        self.lost_until = until;
        self.lost_checked_at = now;
        any
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use wf_application::commands::queue::Partition;
    use wf_storage::cold::{ColdQueue, ColdStore};

    use super::super::super::command::Logged;
    use super::{MOST, ShardState};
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
}
