//! Claim selection on one shard (ADR-013): due Flows, expired leases, and
//! Elixir's order between them.

mod select;

use std::cmp::Reverse;

use wf_application::commands::queue::{ClaimFlows, ClaimedFlow, Partition};

use select::{
    allows_state, claim_token, first_reclaim, modes, next_due, take_due, top_of, worker_text,
};

use super::cold::names::STATE_RUNNING;
use super::credit::CreditPool;
use super::store::{ClaimApplied, ClaimArgs};
use super::{Key, Logged, QueueKey, ShardState};

/// Which index entries a claim step takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Mode {
    /// Scheduled unleased Flows whose due time has come.
    Due,
    /// Running Flows whose lease deadline has passed.
    Expired,
}

/// Claimed Flows and the changes to log, in claim order.
#[derive(Default)]
pub(crate) struct Taken {
    pub(crate) claimed: Vec<ClaimedFlow>,
    pub(crate) logged: Vec<Logged>,
}

/// What a shard could claim now for a request, and how long until a
/// matching Flow falls due or a matching lease expires.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Peeked {
    pub(crate) available: usize,
    pub(crate) wait_ms: Option<u64>,
    /// The highest priority among the due Flows it could claim, and how
    /// many of them have it (audit gap G30).
    pub(crate) top: Option<(u8, usize)>,
}

/// A Flow a claim may take: its key, interned state id, fence and priority.
pub(super) type Candidate = (Key, u32, u64, u8);

pub(super) type Due = std::collections::BTreeMap<(u64, u64), Key>;

impl ShardState {
    /// Claims up to `limit` Flows in Elixir's order; returns them and the
    /// changes to log.
    pub(crate) fn claim(
        &mut self,
        now: u64,
        request: &ClaimFlows,
        (limit, credits): (usize, Option<&CreditPool>),
        partitions: Option<&[Partition]>,
    ) -> Taken {
        // A Flow timed out here starts its retention no earlier than the
        // node's own clock (audit gaps G40, G75).
        let wall = now;
        let now = request.now_ms.unwrap_or(wall);
        let mut taken = Taken::default();
        if !request.running_only() {
            self.time_out_followers((wall, now), request, partitions, &mut taken);
        }
        let mut step = |state: &mut Self, mode: Mode, wanted: usize| {
            let has_work = match mode {
                Mode::Due => state.ready > 0,
                Mode::Expired => state.leased > 0,
            };
            let room = limit.saturating_sub(taken.claimed.len()).min(wanted);
            if has_work && room > 0 {
                state.take(
                    (wall, now),
                    (request, credits),
                    mode,
                    room,
                    partitions,
                    &mut taken,
                );
            }
        };
        if request.running_only() {
            step(self, Mode::Expired, limit);
        } else {
            match request.reclaim {
                None => step(self, Mode::Due, limit),
                Some(ratio) if ratio == 0 || limit == 1 => {
                    step(self, Mode::Due, limit);
                    step(self, Mode::Expired, limit);
                }
                Some(ratio) => {
                    step(self, Mode::Expired, first_reclaim(limit, ratio));
                    step(self, Mode::Due, limit);
                    step(self, Mode::Expired, limit);
                }
            }
        }
        taken
    }

    /// Counts what [`Self::claim`] could take now, up to `limit`, without
    /// changing anything.
    pub(crate) fn peek(
        &self,
        now: u64,
        request: &ClaimFlows,
        limit: usize,
        partitions: Option<&[Partition]>,
    ) -> Peeked {
        let now = request.now_ms.unwrap_or(now);
        let mut available = 0_usize;
        let mut next: Option<u64> = None;
        let mut top = None;
        for mode in modes(request) {
            let found = self.candidates(now, request, *mode, limit, partitions);
            if *mode == Mode::Due {
                top = top_of(&found);
            }
            available = available.saturating_add(found.len());
            let earliest = self
                .matching(request, *mode)
                .filter_map(|(_, due)| next_due(due, now, request, partitions))
                .min();
            next = match (next, earliest) {
                (Some(earlier), Some(at)) => Some(earlier.min(at)),
                (earlier, at) => earlier.or(at),
            };
        }
        Peeked {
            available: available.min(limit),
            wait_ms: next.map(|at| at.saturating_sub(now)),
            top,
        }
    }

    fn state_matches(&self, request: &ClaimFlows, mode: Mode, state_id: u32) -> bool {
        let running = state_id == STATE_RUNNING;
        match mode {
            Mode::Expired => running,
            Mode::Due => {
                !running
                    && (request.states.is_empty()
                        || self
                            .names
                            .name(state_id)
                            .is_some_and(|name| allows_state(request, name)))
            }
        }
    }

    /// Queues of `mode` whose type, state and priority match the request.
    fn matching<'a>(
        &'a self,
        request: &'a ClaimFlows,
        mode: Mode,
    ) -> impl Iterator<Item = (QueueKey, &'a Due)> {
        let type_id = self.names.lookup(&request.flow_type);
        self.queues.iter().filter_map(move |(&queue, due)| {
            let matched = type_id == Some(queue.type_id)
                && !due.is_empty()
                && self.state_matches(request, mode, queue.state_id)
                && request
                    .priority
                    .is_none_or(|priority| priority == queue.priority);
            matched.then_some((queue, due))
        })
    }

    /// Claims up to `limit` matching Flows; a Flow past its active-time
    /// limit is failed instead, as Elixir's claim scan does (audit gap
    /// G21), and the next matching Flow is claimed in its place.
    fn take(
        &mut self,
        (wall, now): (u64, u64),
        claim: (&ClaimFlows, Option<&CreditPool>),
        mode: Mode,
        limit: usize,
        partitions: Option<&[Partition]>,
        taken: &mut Taken,
    ) {
        let mut wanted = limit;
        loop {
            let before = taken.claimed.len();
            let timed_out = self.take_once((wall, now), claim, mode, wanted, partitions, taken);
            let got = taken.claimed.len().saturating_sub(before);
            if timed_out == 0 || got >= wanted {
                return;
            }
            wanted = wanted.saturating_sub(got);
        }
    }

    /// Fails the Flows waiting behind the heads of the request's FIFO lanes
    /// that passed their active-time limit, as Elixir's claim scan does
    /// while a head holds its lane (audit gap G75).
    fn time_out_followers(
        &mut self,
        (wall, now): (u64, u64),
        request: &ClaimFlows,
        partitions: Option<&[Partition]>,
        taken: &mut Taken,
    ) {
        if !self.any_overdue(now) || self.lanes.is_empty() {
            return;
        }
        let followers: Vec<Key> = self
            .matching(request, Mode::Due)
            .filter(|(queue, _)| {
                self.names
                    .name(queue.type_id)
                    .zip(self.names.name(queue.state_id))
                    .is_some_and(|(flow_type, state)| self.fifo(flow_type, state))
            })
            .flat_map(|(queue, _)| self.lane_followers(queue, request, partitions))
            .filter(|key| self.overdue(key, now))
            .collect();
        for key in followers {
            taken.logged.extend(self.time_out_one(wall, now, &key));
        }
    }

    /// One pass of [`Self::take`]; how many candidates it timed out.
    fn take_once(
        &mut self,
        (wall, now): (u64, u64),
        (request, credits): (&ClaimFlows, Option<&CreditPool>),
        mode: Mode,
        limit: usize,
        partitions: Option<&[Partition]>,
        taken: &mut Taken,
    ) -> usize {
        let candidates = self.candidates(now, request, mode, limit, partitions);
        if candidates.is_empty() {
            return 0;
        }
        let worker = worker_text(&request.worker);
        let any_overdue = self.any_overdue(now);
        let reclaim = mode == Mode::Expired;
        let mut timed_out = 0_usize;
        for (key, state_id, fence, _) in candidates {
            if any_overdue && self.overdue(&key, now) {
                let change = self.time_out_one(wall, now, &key);
                timed_out = timed_out.saturating_add(usize::from(change.is_some()));
                taken.logged.extend(change);
                continue;
            }
            let Some(expected_state) = self.names.name(state_id).cloned() else {
                continue;
            };
            let lease_token = claim_token(&worker, now, fence.saturating_add(1));
            let Ok(ClaimApplied::Changed {
                fence: new_fence,
                run_state,
            }) = self.apply_claim_direct(ClaimArgs {
                now,
                partition: &key.0,
                id: &key.1,
                expected_state: &expected_state,
                worker: &request.worker,
                token: &lease_token,
                lease_ms: request.lease_ms,
                reclaim,
            })
            else {
                continue;
            };
            let change = Logged::Claim {
                now,
                partition: key.0.clone(),
                id: key.1.clone(),
                expected_state: expected_state.to_vec(),
                worker: request.worker.clone(),
                token: lease_token.clone(),
                lease_ms: request.lease_ms,
                reclaim,
            };
            let stamped = credits
                .and_then(CreditPool::take)
                .is_some_and(|credit| self.stamp_credit(&key, credit));
            let change = if stamped {
                self.after_image_events(&key, 1).unwrap_or(change)
            } else {
                change
            };
            let record = request.records.as_ref().and_then(|include| {
                let term = self.record_term(&key, include)?;
                Some(self.with_payload_ref(term, now, &key, include))
            });
            taken.claimed.push(ClaimedFlow {
                id: key.1.clone(),
                partition: key.0.name().to_vec(),
                lease_token,
                fence: new_fence,
                run_state,
                record,
            });
            taken.logged.push(change);
        }
        timed_out
    }

    fn candidate_of(&self, key: &Key, priority: u8) -> Option<Candidate> {
        let entry = self.hot(key)?;
        Some((
            key.clone(),
            entry.state_id,
            entry.record.fence().get(),
            priority,
        ))
    }

    /// Index entries of `mode` matching the request whose time has come:
    /// higher priority first, then due time or lease deadline, then creation
    /// order.
    fn candidates(
        &self,
        now: u64,
        request: &ClaimFlows,
        mode: Mode,
        limit: usize,
        partitions: Option<&[Partition]>,
    ) -> Vec<Candidate> {
        let mut matched = self.matching(request, mode);
        let Some((first_queue, first_due)) = matched.next() else {
            return Vec::new();
        };
        let second = matched.next();
        // Common fast path: one non-FIFO queue is already sorted by (due, seq).
        if second.is_none() && (mode != Mode::Due || self.policies.is_empty()) {
            return take_due(first_due, now, request, partitions, limit)
                .filter_map(|(_, key)| self.candidate_of(key, first_queue.priority))
                .collect();
        }
        let mut found: Vec<(Reverse<u8>, (u64, u64), &Key)> = Vec::new();
        for (queue, due) in std::iter::once((first_queue, first_due))
            .chain(second)
            .chain(matched)
        {
            if mode == Mode::Due
                && let Some(heads) = self.lane_heads(queue, now, request, partitions)
            {
                found.extend(
                    heads
                        .into_iter()
                        .map(|(slot, key)| (Reverse(queue.priority), slot, key)),
                );
                continue;
            }
            let eligible = take_due(due, now, request, partitions, limit)
                .map(|(slot, key)| (Reverse(queue.priority), slot, key));
            found.extend(eligible);
        }
        found.sort_unstable_by_key(|(priority, slot, _)| (*priority, *slot));
        found.truncate(limit);
        found
            .into_iter()
            .filter_map(|(Reverse(priority), _, key)| self.candidate_of(key, priority))
            .collect()
    }
}
