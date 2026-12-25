//! Flows whose worker is lost: their leases ended, and a claim that reclaims
//! may take over. The claims that wait are told of them (ADR-013), since a claim
//! that looked before the lease was taken knows nothing of it. The places they
//! hold in their limits are given back when a limit is full (ADR-014 step 15d).

use super::cold::names::STATE_RUNNING;
use super::credit::credit_of;
use super::freed::FreedEntry;
use super::{QueueKey, ShardState};

/// How long after one look for ended leases the next comes, in milliseconds. An
/// idle shard wakes about as often.
const EVERY_MS: u64 = 100;
/// About how many Flows of one type and priority one look takes; more wait for
/// the next.
const MOST: usize = 4_096;

/// What one look for the places of lost Flows gave back.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct GivenBack {
    /// The credits queued for release.
    pub(crate) places: usize,
    /// Whether more leases ended than one look takes.
    pub(crate) more: bool,
}

impl ShardState {
    /// Up to when a look at the leases that ended from `since` to `now` goes,
    /// so that it takes about [`MOST`] of a type and priority.
    fn look_until(&self, since: u64, now: u64) -> u64 {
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
                        .range((since, 0)..=(until, u64::MAX))
                        .nth(MOST.saturating_sub(1))
                })
                .map_or(until, |(&(at, _), _)| at);
            until = until.min(by);
        }
        until
    }

    /// Queues for release the places, in any limit, of the Flows whose leases
    /// ended by `now` and after those of the last look, or that were leased since
    /// and ended before it. Such a Flow still runs
    /// as far as anyone knows, and keeps its credit's name: a release of a
    /// credit already released changes nothing, and an extension that comes late
    /// takes the place again, if there is one.
    pub(crate) fn give_back_lost(&mut self, now: u64) -> GivenBack {
        let since = self.type_buckets.looked.places.saturating_add(1);
        if self.earliest_lease() > now || since > now {
            return GivenBack::default();
        }
        let until = self.look_until(since, now);
        let mut looked = self.type_buckets.looked.places;
        let mut places = 0_usize;
        for (type_id, priority) in self.type_buckets.ended_leases(now) {
            let queue = QueueKey {
                type_id,
                state_id: STATE_RUNNING,
                priority,
            };
            for (&(at, _), &slot) in self
                .queues
                .get(&queue)
                .into_iter()
                .flat_map(|leases| leases.range((since, 0)..=(until, u64::MAX)))
            {
                // No later than the last lease seen: a caller's clock may be
                // ahead of those the next leases are timed by.
                looked = looked.max(at);
                let credit = self
                    .records
                    .slot(slot)
                    .and_then(|entry| credit_of(entry.meta.as_deref()));
                let given_back = credit.is_some_and(|credit| self.places.give_back(credit));
                places = places.saturating_add(usize::from(given_back));
            }
        }
        self.type_buckets.looked.places = looked;
        GivenBack {
            places,
            more: until < now,
        }
    }

    /// Notes the Flows whose leases ended since the last look, as arrivals of
    /// this round, and returns whether there are any. Costs one comparison while
    /// no lease has ended.
    pub(crate) fn note_lost(&mut self, now: u64) -> bool {
        let next = self.lost_checked_at.saturating_add(EVERY_MS);
        if !self.live || self.earliest_lease() > now || now < next {
            return false;
        }
        let since = self.type_buckets.looked.told.saturating_add(1);
        let until = self.look_until(since, now);
        let since = (since, 0);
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
        self.type_buckets.looked.told = until;
        self.lost_checked_at = now;
        any
    }
}

#[cfg(test)]
mod tests;
