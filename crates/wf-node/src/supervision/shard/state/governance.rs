//! Governance records on the shard their name routes to (ADR-014 step 15):
//! a command on one record is decided from its stored form (or cached in-memory
//! `limit::Owner` for [`Kind::Limit`]). Internal `LimitOp` spend/lease/release
//! hot paths mutate the cached owner in place and append compact delta WAL
//! records (`LIMIT_SPEND`, `LIMIT_LEASE`, `LIMIT_RELEASE`) straight into
//! [`RoundLog`], lazily flushing encoded `self.governance` bytes only before
//! snapshots and governance listings.

use wf_application::commands::flow::governance::limit::{
    self, Owner, SpendFast, decide_in_memory, decide_lease_fast, decide_spend_owner,
    release_many_owner,
};
use wf_application::commands::flow::governance::policy::RUNNING_SCOPES;
use wf_application::commands::flow::governance::{Change, Command, Kind, Listed};
use wf_application::commands::queue::{Partition, ServiceError};
use wf_consensus::group::ARCHIVE;
use wf_domain::workflow::Outcome;

use super::super::command::{Logged, RoundLog};
use super::ShardState;
use super::flow::Executed;

mod replay;
#[cfg(test)]
mod tests;

impl ShardState {
    /// Ensures the cached [`Owner`] for `scope` is populated in
    /// `self.limit_owners` and returns a mutable reference without cloning
    /// `scope` on the cache-hit fast path.
    fn cached_limit_mut(&mut self, scope: &[u8]) -> Result<Option<&mut Owner>, ServiceError> {
        if !self.limit_owners.contains_key(scope) {
            let key = (Kind::Limit, scope.to_vec());
            let Some(bytes) = self.governance.get(&key) else {
                return Ok(None);
            };
            let owner = Owner::decode(bytes).ok_or_else(|| {
                ServiceError::rejected("ERR flow limit record is corrupt".to_owned())
            })?;
            self.limit_owners.insert(key.1, owner);
        }
        Ok(self.limit_owners.get_mut(scope))
    }

    /// Removes and returns the cached [`Owner`] slot for `scope` (decoding from
    /// `self.governance` on first access), returning `Err` if corrupt.
    fn load_limit_slot(&mut self, scope: &[u8]) -> Result<Option<Owner>, ServiceError> {
        if let Some(cached) = self.limit_owners.remove(scope) {
            return Ok(Some(cached));
        }
        let key = (Kind::Limit, scope.to_vec());
        match self.governance.get(&key) {
            None => Ok(None),
            Some(bytes) => Owner::decode(bytes).map(Some).ok_or_else(|| {
                ServiceError::rejected("ERR flow limit record is corrupt".to_owned())
            }),
        }
    }

    fn mark_limit_dirty(&mut self, scope: &[u8]) {
        if !self.dirty_limits.contains(scope) {
            self.dirty_limits.insert(scope.to_vec());
        }
    }

    /// Encodes all dirty in-memory limit owners into `self.governance` before
    /// snapshot capture/export or `FLOW.LIMIT.LIST`.
    pub(super) fn flush_dirty_limits(&mut self) -> Option<()> {
        if self.dirty_limits.is_empty() {
            return Some(());
        }
        let scopes: Vec<Vec<u8>> = self.dirty_limits.drain().collect();
        for scope in scopes {
            let Some(owner) = self.limit_owners.get(&scope) else {
                continue;
            };
            let bytes = owner.encode()?;
            self.governance.insert((Kind::Limit, scope), bytes);
        }
        Some(())
    }

    /// Encodes the cached owner for `scope` into `self.governance` and appends
    /// a full `Logged::Governance` record (for changes a delta does not say,
    /// such as a refusal's reclaim marks).
    fn log_full_limit_from_cache(
        &mut self,
        scope: &[u8],
        log: &mut RoundLog,
    ) -> Result<(), ServiceError> {
        let bytes = self
            .limit_owners
            .get(scope)
            .and_then(Owner::encode)
            .ok_or(ServiceError::Unavailable)?;
        self.dirty_limits.remove(scope);
        let key = (Kind::Limit, scope.to_vec());
        let logged = Logged::Governance {
            partition: Partition::parse(scope),
            kind: Kind::Limit.tag(),
            name: scope.to_vec(),
            value: Some(bytes.clone()),
        };
        self.governance.insert(key, bytes);
        log.push(logged);
        Ok(())
    }

    fn commit_limit_slot(
        &mut self,
        scope: &[u8],
        slot: Option<Owner>,
        changed: bool,
    ) -> Result<Option<Logged>, ServiceError> {
        let Some(owner) = slot else {
            return Ok(None);
        };
        let encoded = if changed {
            Some(owner.encode().ok_or(ServiceError::Unavailable)?)
        } else {
            None
        };
        self.limit_owners.insert(scope.to_vec(), owner);
        let Some(bytes) = encoded else {
            return Ok(None);
        };
        self.dirty_limits.remove(scope);
        let key = (Kind::Limit, scope.to_vec());
        let logged = Logged::Governance {
            partition: Partition::parse(scope),
            kind: Kind::Limit.tag(),
            name: scope.to_vec(),
            value: Some(bytes.clone()),
        };
        self.governance.insert(key, bytes);
        Ok(Some(logged))
    }

    /// Decides a command on one governance record.
    pub(crate) fn governance(&mut self, wall: u64, command: &Command) -> Executed {
        if let Command::Limit(limit_cmd) = command {
            let mut slot = match self.load_limit_slot(&limit_cmd.scope) {
                Ok(slot) => slot,
                Err(error) => return (Err(error), None),
            };
            let (reply, changed) = decide_in_memory(&mut slot, limit_cmd, wall);
            let logged = match self.commit_limit_slot(&limit_cmd.scope, slot, changed) {
                Ok(logged) => logged,
                Err(error) => return (Err(error), None),
            };
            return (reply, logged);
        }
        let Some((kind, name)) = command.record() else {
            return (Err(ServiceError::Unavailable), None);
        };
        let key = (kind, name.to_vec());
        let (reply, change) = command.decide(self.governance.get(&key).map(Vec::as_slice), wall);
        let Some(change) = change else {
            return (reply, None);
        };
        let value = match change {
            Change::Put(bytes) => Some(bytes),
            Change::Remove => None,
        };
        let logged = Logged::Governance {
            partition: Partition::parse(&key.1),
            kind: kind.tag(),
            name: key.1.clone(),
            value: value.clone(),
        };
        self.store_governance(key, value);
        (reply, Some(logged))
    }

    /// Fast internal `FLOW.LIMIT.SPEND` mutating the cached [`Owner`] in place
    /// and appending a compact `LIMIT_SPEND` delta record straight into `log`.
    pub(crate) fn limit_spend_fast_into(
        &mut self,
        wall: u64,
        command: &limit::Command,
        log: &mut RoundLog,
    ) -> Result<SpendFast, ServiceError> {
        let fields = match &command.fields {
            Ok(fields) => fields,
            Err(error) => return Err(error.clone()),
        };
        let Some(owner) = self.cached_limit_mut(&command.scope)? else {
            return Err(ServiceError::rejected(
                "ERR flow limit not found".to_owned(),
            ));
        };
        // A member on an earlier version refuses to replay this spend, so its
        // outcome is logged.
        let mut whole = owner.outgrows(command.shard_id, fields.amount);
        let (mut reply, mut changed) = decide_spend_owner(owner, command, wall);
        // All claims under a policy's limit spend from one lease. Those of
        // 0.2.13 had one a worker, and what is left in them would serve nobody:
        // it is free, and the refusal says so.
        if reply.is_err()
            && command.scope.starts_with(RUNNING_SCOPES)
            && owner.gather(command.shard_id)
        {
            (reply, _) = decide_spend_owner(owner, command, wall);
            (whole, changed) = (true, true);
        }
        if !changed {
            return reply;
        }
        if reply.is_ok() && !whole {
            let Ok(late) = &command.late else {
                return Err(ServiceError::Unavailable);
            };
            let now = fields.now_ms.unwrap_or(wall);
            log.push_limit_spend_raw(
                now,
                &command.scope,
                (command.shard_id, fields.amount, fields.ttl_ms),
                late,
            );
            self.mark_limit_dirty(&command.scope);
        } else {
            self.log_full_limit_from_cache(&command.scope, log)?;
        }
        reply
    }

    /// Fast internal `FLOW.LIMIT.LEASE` returning `(lease_available, owner_free)`
    /// and appending a compact `LIMIT_LEASE` delta record straight into `log`.
    pub(crate) fn limit_lease_fast_into(
        &mut self,
        wall: u64,
        command: &limit::Command,
        log: &mut RoundLog,
    ) -> Result<(u64, u64), ServiceError> {
        let mut slot = self.load_limit_slot(&command.scope)?;
        let (reply, changed) = decide_lease_fast(&mut slot, command, wall);
        if let Some(owner) = slot {
            self.limit_owners.insert(command.scope.clone(), owner);
        }
        if !changed {
            return reply;
        }
        if reply.is_ok()
            && let Ok(fields) = &command.fields
        {
            let now = fields.now_ms.unwrap_or(wall);
            log.push_limit_lease_raw(
                now,
                &command.scope,
                (command.shard_id, fields.amount, fields.ttl_ms.unwrap_or(0)),
                &fields.configuration,
            );
            self.mark_limit_dirty(&command.scope);
        } else {
            self.log_full_limit_from_cache(&command.scope, log)?;
        }
        reply
    }

    /// Fast internal multi-shard batched `FLOW.LIMIT.RELEASE` mutating the
    /// cached [`Owner`] in place and appending a compact `LIMIT_RELEASE` delta.
    pub(crate) fn limit_release_batch_into(
        &mut self,
        scope: &[u8],
        batches: &[(u64, Vec<Vec<u8>>)],
        log: &mut RoundLog,
    ) -> Result<u64, ServiceError> {
        let Some(owner) = self.cached_limit_mut(scope)? else {
            return Err(ServiceError::rejected(
                "ERR flow limit not found".to_owned(),
            ));
        };
        let (reply, changed) = release_many_owner(owner, batches);
        if !changed {
            return reply;
        }
        if reply.is_ok() {
            log.push_limit_release_raw(scope, batches);
            self.mark_limit_dirty(scope);
        } else {
            self.log_full_limit_from_cache(scope, log)?;
        }
        reply
    }

    /// This shard's part of a listing.
    pub(crate) fn governance_select(&mut self, command: &Command, wall: u64) -> Listed {
        let kinds = command.listed();
        if kinds.contains(&Kind::Limit) {
            let _ = self.flush_dirty_limits();
        }
        let records: Vec<(Kind, &[u8])> = self
            .governance
            .iter()
            .filter(|((kind, _), _)| kinds.contains(kind))
            .map(|((kind, _), value)| (*kind, value.as_slice()))
            .collect();
        command.select(&records, wall)
    }

    pub(super) fn store_governance(&mut self, key: (Kind, Vec<u8>), value: Option<Vec<u8>>) {
        if key.0 == Kind::User {
            self.show_user(&key.1, value.as_deref());
        } else if key.0 == Kind::Pack {
            self.stored_at(ARCHIVE);
            self.show_pack(&key.1, value.as_deref());
        } else if key.0 == Kind::Limit {
            self.limit_owners.remove(&key.1);
            self.dirty_limits.remove(&key.1);
        }
        match value {
            Some(bytes) => {
                self.governance.insert(key, bytes);
            }
            None => {
                self.governance.remove(&key);
            }
        }
    }

    /// Restores a logged or imaged governance record.
    pub(crate) fn restore_governance(
        &mut self,
        tag: u8,
        name: &[u8],
        value: Option<Vec<u8>>,
    ) -> Result<Outcome, ServiceError> {
        let kind = Kind::from_tag(tag).ok_or(ServiceError::Unavailable)?;
        self.store_governance((kind, name.to_vec()), value);
        Ok(Outcome::Changed)
    }

    /// Every governance record, for a snapshot image: tag, name, form.
    pub(crate) fn governance_records(&self) -> impl Iterator<Item = (u8, &[u8], &[u8])> {
        self.governance
            .iter()
            .map(|((kind, name), value)| (kind.tag(), name.as_slice(), value.as_slice()))
    }
}
