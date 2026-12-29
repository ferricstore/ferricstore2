//! Zero-per-item-allocation claim selection writing directly into a
//! [`PackedClaimedFlows`] reply slab and the round's flat [`RoundLog`].

use std::sync::Arc;

use wf_application::commands::queue::{ClaimFlows, PackedClaimedFlows, Partition};

use super::super::super::command::RoundLog;
use super::super::credit::CreditPool;
use super::super::store::ClaimSlotArgs;
use super::super::{Key, ShardState};
use super::Mode;
use super::select::{first_reclaim, worker_text, write_claim_token};

fn push_packed_claim(
    claimed: &mut PackedClaimedFlows,
    log: &mut RoundLog,
    key: &Key,
    (now, expected_state, worker, token, lease_ms, reclaim): (u64, &[u8], &[u8], &[u8], u64, bool),
    (new_fence, run_state, priority): (u64, &[u8], u8),
    credit: Option<(&[u8], u64, &[u8])>,
) {
    if claimed
        .push(
            &key.1,
            key.0.name(),
            token,
            new_fence,
            (run_state, priority, reclaim),
        )
        .is_some()
    {
        if let Some(credit) = credit {
            log.push_claim_credited_raw(
                now,
                &key.0,
                &key.1,
                (expected_state, worker, token),
                (lease_ms, reclaim),
                credit,
            );
        } else {
            log.push_claim_raw(
                now,
                &key.0,
                &key.1,
                (expected_state, worker, token),
                lease_ms,
                reclaim,
            );
        }
    }
}

impl ShardState {
    /// Claims up to `limit` Flows (governed or ungoverned, without attached
    /// record terms) directly into a [`PackedClaimedFlows`] slab, appending
    /// compact WAL records into `log` with zero per-Flow `Vec<u8>` allocations.
    pub(crate) fn claim_packed(
        &mut self,
        now: u64,
        request: &ClaimFlows,
        (limit, credits): (usize, Option<&CreditPool>),
        partitions: Option<&[Partition]>,
        log: &mut RoundLog,
    ) -> PackedClaimedFlows {
        let wall = now;
        let now = request.now_ms.unwrap_or(wall);
        let mut claimed = PackedClaimedFlows::new();
        if self.on_hold() {
            return claimed;
        }
        self.track_preferred(wall, request);
        if !request.running_only() {
            self.time_out_followers_into((wall, now), request, partitions, log);
        }
        let mut token_buf = std::mem::take(&mut self.token_scratch);
        let mut step = |state: &mut Self, mode: Mode, wanted: usize| {
            let has_work = match mode {
                Mode::Due => state.ready > 0,
                Mode::Expired => state.leased > 0,
            };
            let room = limit.saturating_sub(claimed.len()).min(wanted);
            if has_work && room > 0 {
                state.take_packed(
                    (wall, now),
                    (request, credits),
                    mode,
                    room,
                    partitions,
                    (&mut claimed, &mut token_buf, log),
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
        token_buf.clear();
        self.token_scratch = token_buf;
        claimed
    }

    fn time_out_followers_into(
        &mut self,
        (wall, now): (u64, u64),
        request: &ClaimFlows,
        partitions: Option<&[Partition]>,
        log: &mut RoundLog,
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
            log.extend(self.time_out_one(wall, now, &key));
        }
    }

    fn take_packed(
        &mut self,
        (wall, now): (u64, u64),
        (request, credits): (&ClaimFlows, Option<&CreditPool>),
        mode: Mode,
        limit: usize,
        partitions: Option<&[Partition]>,
        (claimed, token_buf, log): (&mut PackedClaimedFlows, &mut Vec<u8>, &mut RoundLog),
    ) {
        let mut wanted = limit;
        loop {
            let before = claimed.len();
            let timed_out = self.take_once_packed(
                (wall, now),
                (request, credits),
                mode,
                wanted,
                partitions,
                (claimed, token_buf, log),
            );
            let got = claimed.len().saturating_sub(before);
            if timed_out == 0 || got >= wanted {
                return;
            }
            wanted = wanted.saturating_sub(got);
        }
    }

    fn take_once_packed(
        &mut self,
        (wall, now): (u64, u64),
        (request, credits): (&ClaimFlows, Option<&CreditPool>),
        mode: Mode,
        limit: usize,
        partitions: Option<&[Partition]>,
        (claimed, token_buf, log): (&mut PackedClaimedFlows, &mut Vec<u8>, &mut RoundLog),
    ) -> usize {
        let mut candidates = std::mem::take(&mut self.claim_scratch);
        self.candidates_into(now, request, mode, limit, partitions, &mut candidates);
        if candidates.is_empty() {
            self.claim_scratch = candidates;
            return 0;
        }
        let per_item_fixed = request.worker.len().saturating_add(40);
        let est_bytes = candidates.iter().fold(0_usize, |acc, candidate| {
            let Some((key, _)) = self.records.slot_kv(candidate.slot) else {
                return acc;
            };
            acc.saturating_add(key.1.len())
                .saturating_add(key.0.name().len())
                .saturating_add(per_item_fixed)
        });
        claimed.items.reserve(candidates.len());
        claimed.data.reserve(est_bytes);
        let worker = worker_text(&request.worker);
        let worker_arc: Arc<[u8]> = Arc::from(request.worker.as_slice());
        let mut last_fence: Option<u64> = None;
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
                log.extend(change);
                continue;
            }
            let Some(expected_state) =
                self.resolve_state_bytes(candidate.state_id, &mut cached_state)
            else {
                continue;
            };
            let next_fence = candidate.fence.saturating_add(1);
            if last_fence != Some(next_fence) {
                write_claim_token(token_buf, &worker, now, next_fence);
                last_fence = Some(next_fence);
            }
            let args = ClaimSlotArgs {
                slot: candidate.slot,
                now,
                expected_state,
                worker: &request.worker,
                worker_arc: Some(&worker_arc),
                token: token_buf,
                lease_ms: request.lease_ms,
                reclaim,
            };
            if credits.is_none() {
                self.claim_one_uncredited_packed(args, candidate.priority, claimed, log);
                continue;
            }
            let Ok(Some(key)) = self.apply_claim_slot_with(args, |key, new_fence, run_state| {
                let state = (run_state, candidate.priority, reclaim);
                let _ = claimed.push(&key.1, key.0.name(), token_buf, new_fence, state);
                key.clone()
            }) else {
                continue;
            };
            let credit = credits.and_then(|pool| {
                let slot = reserved_ids.get_mut(next_credit)?;
                next_credit = next_credit.saturating_add(1);
                Some(pool.credit(std::mem::take(slot)))
            });
            self.stamp_and_log_packed_claim(
                candidate.slot,
                &key,
                (now, expected_state, &request.worker, token_buf),
                (request.lease_ms, reclaim),
                (credit, fast_credit),
                log,
            );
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

    fn claim_one_uncredited_packed(
        &mut self,
        args: ClaimSlotArgs<'_>,
        priority: u8,
        claimed: &mut PackedClaimedFlows,
        log: &mut RoundLog,
    ) {
        let log_fields = (
            args.now,
            args.expected_state,
            args.worker,
            args.token,
            args.lease_ms,
            args.reclaim,
        );
        let outcome = self.apply_claim_slot_with(args, |key, new_fence, run_state| {
            let taken = (new_fence, run_state, priority);
            push_packed_claim(claimed, log, key, log_fields, taken, None);
        });
        drop(outcome);
    }

    fn stamp_and_log_packed_claim(
        &mut self,
        slot: super::super::records::SlotId,
        key: &super::super::Key,
        (now, expected_state, worker, token): (u64, &[u8], &[u8], &[u8]),
        (lease_ms, reclaim): (u64, bool),
        (credit, fast_credit): (Option<wf_application::commands::flow::effect::Credit>, bool),
        log: &mut RoundLog,
    ) {
        let Some(credit) = credit else {
            log.push_claim_raw(
                now,
                &key.0,
                &key.1,
                (expected_state, worker, token),
                lease_ms,
                reclaim,
            );
            return;
        };
        if fast_credit {
            let (scope, shard_id, res_id) = (
                credit.scope.clone(),
                credit.shard_id,
                credit.reservation_id.clone(),
            );
            if self.stamp_credit_slot(slot, credit, reclaim) {
                log.push_claim_credited_raw(
                    now,
                    &key.0,
                    &key.1,
                    (expected_state, worker, token),
                    (lease_ms, reclaim),
                    (&scope, shard_id, &res_id),
                );
                return;
            }
        } else if self.stamp_credit(key, credit) {
            // The claim itself is in it too: the log has not said it.
            log.extend(self.after_image(key, None).ok());
            return;
        }
        log.push_claim_raw(
            now,
            &key.0,
            &key.1,
            (expected_state, worker, token),
            lease_ms,
            reclaim,
        );
    }
}
