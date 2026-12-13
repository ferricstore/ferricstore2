//! Replay and zero-allocation follower apply for compact limit delta WAL
//! records (`LIMIT_SPEND = 25`, `LIMIT_LEASE = 26`, `LIMIT_RELEASE = 27`).

use wf_application::commands::flow::governance::limit::{
    self, Configuration, Fields, Op, decide_lease_fast, decide_spend_owner, release_many_owner,
    release_many_slices,
};
use wf_application::commands::queue::ServiceError;
use wf_domain::workflow::Outcome;

use super::super::super::command::limit_delta::{
    BorrowedLimit, LimitDelta, visit_borrowed_release_batches,
};
use super::super::ShardState;

impl ShardState {
    /// Replays a decoded [`LimitDelta`] WAL record.
    pub(in super::super) fn apply_limit_delta(
        &mut self,
        delta: &LimitDelta,
    ) -> Result<Outcome, ServiceError> {
        match delta {
            LimitDelta::Spend {
                now,
                scope,
                shard_id,
                amount,
                ttl_ms,
                config,
                ..
            } => self.replay_limit_spend(*now, scope, (*shard_id, *amount, *ttl_ms), config),
            LimitDelta::Lease {
                now,
                scope,
                shard_id,
                amount,
                ttl_ms,
                config,
                ..
            } => self.replay_limit_lease(*now, scope, (*shard_id, *amount, *ttl_ms), config),
            LimitDelta::Release { scope, batches, .. } => {
                let Some(owner) = self.cached_limit_mut(scope)? else {
                    return Err(ServiceError::Unavailable);
                };
                let (reply, changed) = release_many_owner(owner, batches);
                let _ = reply?;
                if changed {
                    self.mark_limit_dirty(scope);
                }
                Ok(Outcome::Changed)
            }
        }
    }

    /// Zero-allocation follower replay for [`BorrowedLimit`].
    pub(in super::super) fn apply_limit_borrowed(
        &mut self,
        limit: &BorrowedLimit<'_>,
    ) -> Result<Outcome, ServiceError> {
        match limit {
            BorrowedLimit::Spend {
                now,
                scope,
                shard_id,
                amount,
                ttl_ms,
                config,
            } => self.replay_limit_spend(*now, scope, (*shard_id, *amount, *ttl_ms), config),
            BorrowedLimit::Lease {
                now,
                scope,
                shard_id,
                amount,
                ttl_ms,
                config,
            } => self.replay_limit_lease(*now, scope, (*shard_id, *amount, *ttl_ms), config),
            BorrowedLimit::Release {
                scope,
                batches_bytes,
            } => self.replay_limit_release_borrowed(scope, batches_bytes),
        }
    }

    fn replay_limit_release_borrowed(
        &mut self,
        scope: &[u8],
        batches_bytes: &[u8],
    ) -> Result<Outcome, ServiceError> {
        let Some(owner) = self.cached_limit_mut(scope)? else {
            return Err(ServiceError::Unavailable);
        };
        let mut changed = false;
        let mut refused = None;
        let mut ids_scratch = Vec::new();
        visit_borrowed_release_batches(batches_bytes, &mut ids_scratch, |shard_id, ids| {
            let (released, did_change) = release_many_slices(owner, shard_id, ids);
            changed |= did_change;
            if let Err(error) = released {
                refused.get_or_insert(error);
            }
        })
        .map_err(|_| ServiceError::Unavailable)?;
        if let Some(error) = refused {
            return Err(error);
        }
        if changed {
            self.mark_limit_dirty(scope);
        }
        Ok(Outcome::Changed)
    }

    fn replay_limit_spend(
        &mut self,
        now: u64,
        scope: &[u8],
        (shard_id, amount, ttl_ms): (u64, u64, Option<u64>),
        config: &Configuration,
    ) -> Result<Outcome, ServiceError> {
        let Some(owner) = self.cached_limit_mut(scope)? else {
            return Err(ServiceError::Unavailable);
        };
        let command = limit::Command::internal(
            Op::Spend,
            scope.to_vec(),
            shard_id,
            Fields {
                amount,
                ttl_ms,
                now_ms: Some(now),
                ..Fields::default()
            },
            config.clone(),
        );
        let (reply, changed) = decide_spend_owner(owner, &command, now);
        let _ = reply?;
        if changed {
            self.mark_limit_dirty(scope);
        }
        Ok(Outcome::Changed)
    }

    fn replay_limit_lease(
        &mut self,
        now: u64,
        scope: &[u8],
        (shard_id, amount, ttl_ms): (u64, u64, u64),
        config: &Configuration,
    ) -> Result<Outcome, ServiceError> {
        let mut slot = self.load_limit_slot(scope)?;
        let command = limit::Command::internal(
            Op::Lease,
            scope.to_vec(),
            shard_id,
            Fields {
                amount,
                ttl_ms: Some(ttl_ms),
                now_ms: Some(now),
                configuration: config.clone(),
                ..Fields::default()
            },
            Configuration::default(),
        );
        let (reply, changed) = decide_lease_fast(&mut slot, &command, now);
        if let Some(owner) = slot {
            self.limit_owners.insert(scope.to_vec(), owner);
        }
        let _ = reply?;
        if changed {
            self.mark_limit_dirty(scope);
        }
        Ok(Outcome::Changed)
    }
}
