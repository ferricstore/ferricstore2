//! Claim selection on one shard (ADR-013): due Flows, expired leases, and
//! Elixir's order between them.

mod packed;
mod select;

use std::sync::Arc;

use wf_application::commands::queue::{ClaimFlows, ClaimedFlow, Partition};

pub(crate) use select::Ranking;
use select::{claim_token, first_reclaim, modes, next_due, top_of, worker_text};

use super::super::command;
use super::cold::names::STATE_RUNNING;
use super::credit::CreditPool;
use super::records::SlotId;
use super::store::ClaimSlotArgs;
use super::{Key, Logged, ShardState};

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
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Peeked {
    pub(crate) available: usize,
    pub(crate) wait_ms: Option<u64>,
    /// The highest priority among the due Flows it could claim, and how
    /// many of them have it (audit gap G30).
    pub(crate) top: Option<(u8, usize)>,
    /// What it could give a claim that prefers partitions or states (ADR-050,
    /// ADR-066).
    pub(crate) ranking: Option<Box<Ranking>>,
}

/// A Flow a claim may take: its hot slab slot, interned state id, fence, and
/// priority (`Copy`, 24 bytes, zero `Arc` refcounts).
#[derive(Clone, Copy, Debug)]
pub(super) struct Candidate {
    pub(super) slot: SlotId,
    pub(super) state_id: u32,
    pub(super) fence: u64,
    pub(super) priority: u8,
}

pub(super) type Due = super::ordered::OrderedMap<(u64, u64), SlotId>;

impl ShardState {
    /// How long, in milliseconds, the Flow that waits longest has been due at
    /// `now`: 0 with none (ADR-051). It looks once at each type, state and
    /// priority with a Flow.
    pub(crate) fn oldest_due(&self, now: u64) -> u64 {
        self.queues
            .iter()
            .filter(|(queue, _)| queue.state_id != STATE_RUNNING)
            .filter_map(|(_, due)| due.first_key_value())
            .map(|(&(at, _), _)| now.saturating_sub(at))
            .max()
            .unwrap_or(0)
    }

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
        if self.on_hold() {
            return taken;
        }
        self.track_preferred(wall, request);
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
    /// changing any Flow.
    pub(crate) fn peek(
        &mut self,
        wall: u64,
        request: &ClaimFlows,
        limit: usize,
        partitions: Option<&[Partition]>,
    ) -> Peeked {
        if self.on_hold() {
            return Peeked::default();
        }
        let now = request.now_ms.unwrap_or(wall);
        self.track_preferred(wall, request);
        if let Some(prefer) = request.prefer.as_deref() {
            return self.peek_preferring(now, request, prefer, limit, partitions);
        }
        let mut available = 0_usize;
        let mut next: Option<u64> = None;
        let mut top = None;
        let mut found = Vec::new();
        for mode in modes(request) {
            self.candidates_into(now, request, *mode, limit, partitions, &mut found);
            if *mode == Mode::Due {
                top = top_of(&found);
            }
            available = available.saturating_add(found.len());
            let earliest = self
                .matching(request, *mode)
                .filter_map(|(_, due)| next_due(due, &self.records, now, request, partitions))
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
            ranking: None,
        }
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
        let mut candidates = std::mem::take(&mut self.claim_scratch);
        self.candidates_into(now, request, mode, limit, partitions, &mut candidates);
        if candidates.is_empty() {
            self.claim_scratch = candidates;
            return 0;
        }
        let worker = worker_text(&request.worker);
        let worker_arc: Arc<[u8]> = Arc::from(request.worker.as_slice());
        let any_overdue = self.any_overdue(now);
        let reclaim = mode == Mode::Expired;
        let fast_credit = credits.is_some() && !self.has_indexed_attr_policy(&request.flow_type);
        let mut cached_state: Option<(u32, Arc<[u8]>)> = None;
        let mut reserved_ids = credits
            .map(|pool| pool.take_up_to(candidates.len()))
            .unwrap_or_default();
        let mut next_credit = 0_usize;
        let mut timed_out = 0_usize;
        for candidate in &candidates {
            if any_overdue && let Some(key) = self.overdue_slot(candidate.slot, now) {
                let change = self.time_out_one(wall, now, &key);
                timed_out = timed_out.saturating_add(usize::from(change.is_some()));
                taken.logged.extend(change);
                continue;
            }
            let Some(expected_state) =
                self.resolve_state_bytes(candidate.state_id, &mut cached_state)
            else {
                continue;
            };
            let lease_token = claim_token(&worker, now, candidate.fence.saturating_add(1));
            let Ok(Some((key, new_fence, run_state))) = self.apply_claim_slot_with(
                ClaimSlotArgs {
                    slot: candidate.slot,
                    now,
                    expected_state,
                    worker: &request.worker,
                    worker_arc: Some(&worker_arc),
                    token: &lease_token,
                    lease_ms: request.lease_ms,
                    reclaim,
                },
                |key, new_fence, run_state| (key.clone(), new_fence, run_state.to_vec()),
            ) else {
                continue;
            };
            let credit = credits.and_then(|pool| {
                let slot = reserved_ids.get_mut(next_credit)?;
                next_credit = next_credit.saturating_add(1);
                Some(pool.credit(std::mem::take(slot)))
            });
            let change = self.stamp_and_encode_claim(
                candidate.slot,
                &key,
                (now, expected_state, &request.worker, &lease_token),
                (request.lease_ms, reclaim),
                (credit, fast_credit),
            );
            let record = request.records.as_ref().and_then(|include| {
                let term = self.record_term(&key, include)?;
                Some(self.with_references(&key, term, now, include))
            });
            taken.claimed.push(ClaimedFlow {
                id: key.1.to_vec(),
                partition: key.0.name().to_vec(),
                lease_token,
                fence: new_fence,
                run_state,
                priority: candidate.priority,
                reclaimed: reclaim,
                record,
            });
            taken.logged.extend(change);
        }
        if let Some(pool) = credits
            && next_credit < reserved_ids.len()
        {
            pool.return_unused(reserved_ids.split_off(next_credit));
        }
        candidates.clear();
        self.claim_scratch = candidates;
        timed_out
    }

    fn stamp_and_encode_claim(
        &mut self,
        slot: super::records::SlotId,
        key: &super::Key,
        (now, expected_state, worker, token): (u64, &[u8], &[u8], &[u8]),
        (lease_ms, reclaim): (u64, bool),
        (credit, fast_credit): (Option<wf_application::commands::flow::effect::Credit>, bool),
    ) -> Option<Logged> {
        let Some(credit) = credit else {
            return command::encode_claim_raw(
                now,
                &key.0,
                &key.1,
                (expected_state, worker, token),
                lease_ms,
                reclaim,
            )
            .map(Logged::Raw);
        };
        if fast_credit {
            let (scope, shard_id, res_id) = (
                credit.scope.clone(),
                credit.shard_id,
                credit.reservation_id.clone(),
            );
            if self.stamp_credit_slot(slot, credit, reclaim) {
                return command::encode_claim_credited_raw(
                    now,
                    &key.0,
                    &key.1,
                    (expected_state, worker, token),
                    (lease_ms, reclaim),
                    (&scope, shard_id, &res_id),
                )
                .map(Logged::Raw);
            }
        } else if self.stamp_credit(key, credit) {
            // The claim itself is in it too: the log has not said it.
            return self.after_image(key, None).ok();
        }
        command::encode_claim_raw(
            now,
            &key.0,
            &key.1,
            (expected_state, worker, token),
            lease_ms,
            reclaim,
        )
        .map(Logged::Raw)
    }
}
